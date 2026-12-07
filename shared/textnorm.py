"""Chuẩn hoá văn bản dùng chung cho crawler, Spark job và API.

- track_key(): khoá định danh 1 bài hát xuyên nền tảng (entity resolution đơn giản)
- genre_bucket(): gom thể loại của nhiều nền tảng về ~10 nhóm chung

Chỉ dùng thư viện chuẩn để chạy được trong Spark executor mà không cần cài thêm.
"""
import re
import hashlib
import unicodedata

# ----------------------------------------------------------------- cơ bản
def strip_accents(s):
    """'Sơn Tùng M-TP' -> 'Son Tung M-TP' (giữ nguyên hoa/thường)."""
    if not s:
        return ""
    s = s.replace("đ", "d").replace("Đ", "D")
    s = unicodedata.normalize("NFD", s)
    return "".join(c for c in s if unicodedata.category(c) != "Mn")


def norm_text(s):
    """Chữ thường, bỏ dấu, chỉ giữ chữ-số, gộp khoảng trắng."""
    s = strip_accents(s or "").lower()
    s = re.sub(r"[^0-9a-z]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def slug(s):
    return norm_text(s).replace(" ", "-")


def has_diacritics(s):
    """True nếu chuỗi có dấu tiếng Việt (người gõ có dấu)."""
    s = s or ""
    return strip_accents(s) != s


# ----------------------------------------------------------------- bài hát
_BRACKET_NOISE = re.compile(
    r"\s*[\(\[【][^\)\]】]*?\b(feat|ft|with|w/|prod|official|mv|m/v|lyric|lyrics|audio|video|visuali[sz]er|"
    r"teaser|performance|vietsub|karaoke|4k|hd|from|ost|soundtrack|nhạc phim|theme song)\b[^\)\]】]*[\)\]】]",
    re.I,
)
_FEAT_TAIL = re.compile(r"\s+(?:feat\.?|ft\.?|featuring)\s+.*$", re.I)
_PIPE_TAIL = re.compile(r"\s*[|｜]\s*.*$")
_ARTIST_SPLIT = re.compile(r"\s*(?:,|&|;|/|×|\+|\bx\b|\bft\.?(?=\s)|\bfeat\.?(?=\s)|\bfeaturing\b|\bwith\b|\bvà\b)\s*", re.I)


def clean_title(title):
    """Bỏ phần '(feat. ...)', '(Official MV)', '| Lyrics'... khỏi tên bài."""
    t = unicodedata.normalize("NFC", title or "").strip()
    t = _BRACKET_NOISE.sub(" ", t)
    t = _FEAT_TAIL.sub("", t)
    t = _PIPE_TAIL.sub("", t)
    return re.sub(r"\s+", " ", t).strip() or unicodedata.normalize("NFC", title or "").strip()


def split_artists(artists):
    """Nhận str hoặc list, trả về list tên nghệ sĩ đã tách."""
    if artists is None:
        return []
    if isinstance(artists, (list, tuple)):
        out = []
        for a in artists:
            out.extend(split_artists(a))
        return list(dict.fromkeys(out))
    parts = _ARTIST_SPLIT.split(unicodedata.normalize("NFC", str(artists)).replace("\xa0", " "))
    return list(dict.fromkeys(p.strip() for p in parts if p and p.strip()))


_VIDEO_NOISE = re.compile(r"\b(official|music video|mv|m/v|lyric|lyrics|audio|visuali[sz]ed?r?|album|track no|chapter|"
                          r"teaser|trailer|live stage|performance|vietsub|karaoke|4k)\b", re.I)
_CHANNEL_SUFFIX = re.compile(r"\s*(-\s*topic|official|music|entertainment|channel|records|media|vevo|tv)\s*$", re.I)


def clean_channel_name(name):
    """'DatG Music' -> 'DatG', 'Hoàng K Official' -> 'Hoàng K' (tên kênh YouTube -> tên nghệ sĩ)."""
    n = (name or "").strip()
    for _ in range(2):
        n = _CHANNEL_SUFFIX.sub("", n).strip()
    return n or (name or "").strip()


def _compact(s):
    return norm_text(s).replace(" ", "")


def _is_artist(segment, artists):
    seg = _compact(segment)
    if len(seg) < 2:
        return False
    for a in split_artists(artists):
        ca = _compact(clean_channel_name(a))
        if len(ca) >= 3 and (ca in seg or seg in ca):
            return True
    return False


def clean_video_title(title, artists):
    """Tên video YouTube -> tên bài.
    'PHƯƠNG MỸ CHI x DTAP | 'THIÊN ĐƯỜNG...' | OFFICIAL MV' -> 'THIÊN ĐƯỜNG...'
    'GIÁ NHƯ ANH LÀ EM - LỆ QUYÊN | OFFICIAL MUSIC VIDEO'   -> 'GIÁ NHƯ ANH LÀ EM'
    """
    segs = [x.strip(" '\"“”‘’") for x in re.split(r"[|｜]", title or "") if x.strip(" '\"“”‘’")]
    keep = [x for x in segs if not _VIDEO_NOISE.search(x)] or segs[:1]
    # Không bỏ cả segment "TÊN BÀI - NGHỆ SĨ" chỉ vì nó chứa tên nghệ sĩ.
    # Nhưng vẫn bỏ segment chỉ có nghệ sĩ như "JACK - J97" hay "PHƯƠNG MỸ CHI x DTAP".
    artist_compact = {_compact(a) for a in split_artists(artists)}
    cand = []
    for x in keep:
        parts = re.split(r"\s+[-–—]\s+", x, maxsplit=1)
        whole_is_artist = _compact(x) in artist_compact
        mixed_song_artist = (len(parts) == 2 and
                             (_is_artist(parts[0], artists) != _is_artist(parts[1], artists)))
        if not whole_is_artist and (mixed_song_artist or not _is_artist(x, artists)):
            cand.append(x)
    cand = cand or keep
    t = cand[0] if cand else (title or "")
    parts = re.split(r"\s+[-–—]\s+", t, maxsplit=1)
    if len(parts) == 2:
        left, right = parts
        if _is_artist(left, artists) and not _is_artist(right, artists):
            t = right
        elif _is_artist(right, artists) and not _is_artist(left, artists):
            t = left
    return clean_title(t.strip(" '\"“”‘’"))


def track_key(title, artists):
    """Khoá bài hát: '<tên bài>__<nghệ sĩ chính>' dạng slug, ví dụ 'tim-em__hngle'."""
    arts = split_artists(artists)
    primary = arts[0] if arts else "unknown"
    def identity_slug(value):
        normalized = unicodedata.normalize('NFC', strip_accents(value)).casefold()
        base = slug(value)
        if any(ord(c) > 127 and c.isalnum() for c in normalized):
            # Keep existing Latin keys stable; preserve non-Latin identity with a hash.
            digest = hashlib.sha256(normalized.encode('utf-8')).hexdigest()[:16]
            return (base or 'unicode') + '-' + digest
        return base or 'unknown'
    return f"{identity_slug(clean_title(title))}__{identity_slug(primary)}"


def parse_count(s):
    """'1,2K' / '3.4M' / '12 N' / '1.234' -> int. Dùng cho số like dạng chữ."""
    if s is None:
        return 0
    if isinstance(s, (int, float)):
        return int(s)
    t = str(s).strip().replace("\xa0", " ").upper()
    m = re.match(r"^([\d.,]+)\s*([KMB]|N|TR|T)?", t)
    if not m:
        return 0
    num, unit = m.group(1), m.group(2)
    if unit:
        num = float(num.replace(",", "."))
        mult = {"K": 1e3, "N": 1e3, "M": 1e6, "TR": 1e6, "B": 1e9, "T": 1e9}[unit]
        return int(num * mult)
    return int(re.sub(r"[.,]", "", num) or 0)


# ----------------------------------------------------------------- thể loại
GENRE_BUCKETS = ["V-Pop", "Rap Việt", "Nhạc Trữ Tình", "EDM/Remix", "Indie/Rock Việt", "Nhạc Trịnh/Tiền Chiến",
                 "Quê Hương/Cải Lương", "US-UK", "K-Pop/Châu Á", "Khác"]


def genre_bucket(genres, title="", artists=None):
    """Gom danh sách thể loại (Zing/Apple/playlist) thành 1 nhóm chung."""
    gs = [norm_text(g) for g in (genres or []) if g]
    joined = " | ".join(gs)
    text_vn = has_diacritics(title) or any(has_diacritics(a) for a in split_artists(artists))
    is_vn = text_vn or any(k in joined for k in ("viet", "v pop", "nhac tre"))

    def has(*keys):
        return any(k in joined for k in keys)

    if has("trinh", "tien chien"):
        return "Nhạc Trịnh/Tiền Chiến"
    if has("tru tinh", "bolero", "nhac vang"):
        return "Nhạc Trữ Tình"
    if has("cai luong", "que huong", "dan ca", "cach mang"):
        return "Quê Hương/Cải Lương"
    # tên bài/nghệ sĩ có dấu tiếng Việt -> không xếp vào nhạc ngoại dù playlist gắn nhãn ngoại
    if has("au my", "us uk") and not has("viet") and not text_vn:
        return "US-UK"
    if has("han quoc", "k pop", "kpop", "nhat ban", "j pop", "hoa ngu", "c pop", "chau a") and not text_vn:
        return "K-Pop/Châu Á"
    if has("rap", "hip hop"):
        return "Rap Việt" if is_vn else "US-UK"
    if has("edm", "remix", "dance", "electronic", "house", "trance"):
        return "EDM/Remix" if is_vn else "US-UK"
    if has("indie", "rock", "alternative"):
        return "Indie/Rock Việt" if is_vn else "US-UK"
    if has("v pop", "nhac tre", "viet nam", "nhac phim", "vietnamese"):
        return "V-Pop"
    if has("pop", "r b", "soul", "singer"):
        return "V-Pop" if is_vn else "US-UK"
    return "V-Pop" if is_vn else "Khác"


def genre_hint_from_playlist(name):
    """'Top 100 Nhạc Trữ Tình Hay Nhất' -> 'Nhạc Trữ Tình'."""
    t = re.sub(r"(?i)^top\s*\d+\s*", "", name or "")
    t = re.sub(r"(?i)\s*(hay nhất|việt nam hay nhất)$", "", t)
    t = re.sub(r"(?i)^bài hát\s+", "", t)
    return t.strip()

"""Chạy: python -m pytest tests -q   (hoặc: python tests/test_textnorm.py)"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "shared"))

from textnorm import (clean_channel_name, clean_title, clean_video_title,  # noqa: E402
                      genre_bucket, genre_hint_from_playlist, parse_count, split_artists,
                      track_key)

def test_track_key_cross_platform():
    # Spotify embed / Apple RSS / YouTube chart cùng 1 bài
    k1 = track_key("Tìm Em (feat. Bảo Anh)", "Hngle,\xa0Bảo Anh")
    k2 = track_key("Tìm Em (feat. Bảo Anh)", "Hngle")
    k3 = track_key("TÌM EM", ["Hngle", "Bảo Anh"])
    assert k1 == k2 == k3 == "tim-em__hngle"
    assert track_key("LƯU NIÊN", ["Jack - J97"]) == "luu-nien__jack-j97"
    assert track_key("Bơ Vơ", "Hoài Lâm") == "bo-vo__hoai-lam"
    # remix là bài khác
    assert track_key("Tìm Em (Remix)", "Hngle") != k1


def test_clean_title_and_artists():
    assert clean_title("Nơi Này Có Anh | Official Music Video") == "Nơi Này Có Anh"
    assert clean_title("Hãy Trao Cho Anh (Official MV)") == "Hãy Trao Cho Anh"
    assert clean_title("See Tình ft. Binz") == "See Tình"
    assert split_artists("Sơn Tùng M-TP, Snoop Dogg & Madison Beer") == ["Sơn Tùng M-TP", "Snoop Dogg", "Madison Beer"]
    assert split_artists("Jack - J97") == ["Jack - J97"]


def test_youtube_video_titles():
    # các tên video thật lấy từ BXH YouTube Việt Nam
    assert clean_video_title("PHƯƠNG MỸ CHI x DTAP | 'THIÊN ĐƯỜNG VỚI NGƯỜI THƯƠNG' | OFFICIAL MUSIC VIDEO",
                             ["Phương Mỹ Chi"]) == "THIÊN ĐƯỜNG VỚI NGƯỜI THƯƠNG"
    assert clean_video_title("GIÁ NHƯ ANH LÀ EM - LỆ QUYÊN | OFFICIAL MUSIC VIDEO", ["Lệ Quyên"]) == "GIÁ NHƯ ANH LÀ EM"
    assert clean_video_title("JACK - J97 | TAM THÁI TỬ | Album TAM THÁI TỬ - Track No.11", ["Jack - J97"]) == "TAM THÁI TỬ"
    assert clean_video_title("Ác Mộng Đẹp - Đạt G | Chapter 3: Đẹp | Album \"Ác Mộng Đẹp\"", ["DatG Music"]) == "Ác Mộng Đẹp"
    assert clean_video_title("MAIQUINN - Một Người Như Thế (ft. KIMLONG) | OFFICIAL VISUALIZED BEAUTY",
                             ["MAIQUINN"]) == "Một Người Như Thế"
    assert clean_video_title("Trăm Năm Chỉ Một Người – Một Đời Chỉ Yêu Một Người | Hoàng K Official",
                             ["Hoàng K Official"]) == "Trăm Năm Chỉ Một Người – Một Đời Chỉ Yêu Một Người"
    assert clean_video_title("LƯU NIÊN", ["Jack - J97"]) == "LƯU NIÊN"
    assert clean_video_title("LƯU NIÊN - NGUYỄN ĐÌNH VŨ | JACK J97 | TAM THÁI TỬ | COVER",
                             ["Nguyễn Đình Vũ"]) == "LƯU NIÊN"
    assert clean_channel_name("DatG Music") == "DatG"
    assert clean_channel_name("Hoàng K Official") == "Hoàng K"


def test_genre_bucket():
    assert genre_bucket(["Việt Nam", "V-Pop"]) == "V-Pop"
    assert genre_bucket(["Việt Nam", "Rap Việt"]) == "Rap Việt"
    assert genre_bucket(["Nhạc Trữ Tình"]) == "Nhạc Trữ Tình"
    assert genre_bucket(["Pop"], title="Patient Zero", artists="Taylor Swift") == "US-UK"
    assert genre_bucket(["Hip-Hop/Rap"], title="Tháp Drill Tự Do", artists="MCK") == "Rap Việt"
    assert genre_bucket([], title="Bơ Vơ", artists="Hoài Lâm") == "V-Pop"
    assert genre_bucket(["K-Pop"]) == "K-Pop/Châu Á"
    # Zing gắn LAVIEM vào playlist 'Nhạc Nhật Bản' nhưng nghệ sĩ Việt -> không phải nhạc ngoại
    assert genre_bucket(["Nhật Bản"], title="LAVIEM", artists=['TINH HÀ "SAY HI"', "Quang Hùng MasterD"]) == "V-Pop"
    assert genre_hint_from_playlist("Top 100 Nhạc Trữ Tình Hay Nhất") == "Nhạc Trữ Tình"
    assert genre_hint_from_playlist("Top 100 Bài Hát Nhạc Trẻ Hay Nhất") == "Nhạc Trẻ"


def test_parse_count():
    assert parse_count("1,2K") == 1200
    assert parse_count("3.4M") == 3400000
    assert parse_count("12 N") == 12000
    assert parse_count("1.234") == 1234
    assert parse_count(None) == 0


def test_unicode_normalization_and_duplicate_artists():
    import unicodedata
    title = "Tìm Em"
    artist = "Bảo Anh"
    assert clean_title(unicodedata.normalize("NFD", title)) == title
    assert split_artists([artist, unicodedata.normalize("NFD", artist), None]) == [artist]
    assert track_key(unicodedata.normalize("NFD", title), [artist]) == track_key(title, [artist])


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("PASS", name)

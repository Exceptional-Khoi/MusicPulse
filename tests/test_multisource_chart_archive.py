from pathlib import Path
import runpy

import pytest

archive = runpy.run_path(str(Path(__file__).resolve().parents[1] /
                            "scripts" / "backfill-vn-chart-sources.py"))

EDITION = """
<select><option value="2026-12-04" selected="">Dec 4</option></select>
<table><caption>YouTube Vietnam</caption>
<tr class="recent-entry"><td class="rank-cell">1<span>NEW</span></td>
<td><img src="https://i.ytimg.com/vi/KIvToUOc2Tc/hqdefault.jpg">
<a class="entity-name" href="/video/sample-0581947f">SUPERCAR</a>
<a class="entity-sub" href="/artist/sample">Sơn Tùng M-TP</a></td></tr>
</table>
"""


def test_archive_reads_ranked_rows_with_html_attributes():
    [(rank, track)] = archive["edition_rows"](EDITION, "youtube_chartive", "2026-12-04")

    assert rank == 1
    assert track["platform_id"] == "KIvToUOc2Tc"
    assert track["title"] == "SUPERCAR"


def test_archive_rejects_wrong_edition_even_when_ranks_exist():
    with pytest.raises(ValueError, match="requested date"):
        archive["edition_rows"](EDITION, "youtube_chartive", "2026-12-03")

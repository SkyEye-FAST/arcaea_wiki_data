"""Exercise release planning and publication without a live Wiki."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from arcaea_wiki_data import release_pages as release


class ReleaseTests(unittest.TestCase):
    """Simulate a release with existing content and a newly awakened partner."""

    def setUp(self):
        """Build two small snapshots and a mock MediaWiki API."""
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.old = self.root / "old"
        for root, version in [(self.old, "1.0.0"), (self.root, "1.1.0")]:
            (root / "songs").mkdir(parents=True)
            (root / "char").mkdir()
            (root / "version").write_text(version)
            songs = [{"id": "hidden"}, {"id": "existing", "title_localized": {"en": "Old"}}]
            chars = [{"character_id": 1}]
            packs = [{"id": "old"}]
            if root == self.root:
                songs.append(
                    {
                        "id": "new",
                        "title_localized": {"en": "New"},
                        "set": "pack",
                        "bg_inverse": "inverse",
                        "difficulties": [{"bg": "test_light"}],
                    }
                )
                chars.append(
                    {
                        "character_id": 2,
                        "base_character": True,
                        "name": "amiya",
                        "uncap_cores": [1],
                        "uncap_version_from": version,
                    }
                )
                packs.append({"id": "pack", "name_localized": {"en": "Pack"}})
            (root / "songs/songlist").write_text(json.dumps({"songs": songs}))
            (root / "songs/packlist").write_text(json.dumps({"packs": packs}))
            (root / "char/characters.json").write_text(json.dumps(chars))
            (root / "tl.json").write_text(json.dumps({"Amiya": {"zh-Hans": "阿米娅"}}))
        release.prepare(self.old, self.root)
        self.delta = release.read(self.root, release.MANIFEST)
        self.site = Mock(userinfo={"name": "Bot"}, tokens={"csrf": "test"})
        self.site.simple_request.return_value.submit.return_value = {"edit": {"result": "Success"}}
        self.existing = {"Pack"}

        def page(site, title):
            obj = Mock(site=site, latest_revision_id=42)
            obj.text = '{"1":{"name":"Old"}}' if title == release.SUMMARY else "{}"
            obj.namespace.return_value = 0
            obj.exists.return_value = title in self.existing
            return obj

        self.enterContext(patch.object(release.sync_wiki.pywikibot, "Page", side_effect=page))
        self.enterContext(patch.object(release.sync_wiki, "materialize_password_file_from_env"))
        self.enterContext(
            patch.object(release, "site_has_file", side_effect=lambda _, f: f.endswith(".png"))
        )

    def test_create_and_retry(self):
        """Keep the delta on retries and prevent overwrites even after planning."""
        release.prepare(self.root, self.root)
        self.assertEqual(self.delta, release.read(self.root, release.MANIFEST))
        self.assertEqual(self.delta["backgrounds"], ["test_light"])
        release.publish(self.site, self.root, self.delta, False)
        edits = {c.kwargs["title"]: c.kwargs for c in self.site.simple_request.call_args_list}
        self.assertIn(
            "Background test light.png", edits["Category:采用test_light背景的曲目"]["text"]
        )
        self.assertIn("Category:V1.1.0添加觉醒形态的搭档", edits)
        self.assertIn("Category:Pack曲包曲目", edits)
        self.assertIn("{{搭档信息|id=2", edits["阿米娅"]["text"])
        self.assertIn("{{曲目信息|id=new}}", edits["New"]["text"])
        for title, edit in edits.items():
            self.assertEqual(edit["bot"], 1)
            self.assertEqual(edit["assert"], "bot")
            if title == release.SUMMARY:
                self.assertEqual(edit["baserevid"], 42)
                self.assertEqual(json.loads(edit["text"])["1"], {"name": "Old"})
            else:
                self.assertEqual(edit["createonly"], 1)

    def test_preview_and_rights(self):
        """Refuse any write during preview or without the bot right."""
        release.publish(self.site, self.root, self.delta, True)
        self.site.login.assert_not_called()
        self.site.has_right.side_effect = lambda right: right != "bot"
        with self.assertRaises(RuntimeError):
            release.publish(self.site, self.root, self.delta, False)
        self.site.simple_request.assert_not_called()

    def test_existing_and_ambiguous(self):
        """Leave existing pages and uncertain partner names to editors."""
        self.existing.add("New")
        (self.root / "tl.json").write_text("{}")
        release.publish(self.site, self.root, self.delta, False)
        titles = {c.kwargs["title"] for c in self.site.simple_request.call_args_list}
        self.assertFalse(titles & {"New", "阿米娅", release.SUMMARY})

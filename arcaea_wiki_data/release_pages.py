"""Prepare a per-version delta and create missing Wiki articles after data sync."""

import argparse
import json
import re
from collections import Counter
from pathlib import Path

from arcaea_wiki_data import sync_wiki
from arcaea_wiki_data.paths import INTL_OUTPUT

SUMMARY = "Template:PartnerSummary.json"
MANIFEST = "release.json"


def read(root, path):
    """Load one JSON resource from the specified snapshot."""
    return json.loads((root / path).read_bytes())


def backgrounds(songs):
    """Collect primary song and chart backgrounds used by SongTable categories."""
    return {
        row["bg"]
        for song in songs
        for row in [song, *song.get("difficulties", [])]
        if row.get("bg")
    }


def prepare(old, root):
    """Store new IDs before committing outputs so failed publication can retry."""
    version = (root / "version").read_text().strip()
    if (old / "version").read_text().strip() == version:
        return  # Retain the previous delta for force_wiki_sync retries.
    before = read(old, "songs/songlist")["songs"]
    after = read(root, "songs/songlist")["songs"]
    old_ids = {s["id"] for s in before}
    old_chars = {c["character_id"] for c in read(old, "char/characters.json")}
    old_packs = {p["id"] for p in read(old, "songs/packlist")["packs"]}
    characters = read(root, "char/characters.json")
    if not old_ids or not old_chars:
        raise ValueError("Missing release baseline")
    delta = {
        "version": version,
        "songs": [s["id"] for s in after if s["id"] not in old_ids],
        "partners": [c["character_id"] for c in characters if c["character_id"] not in old_chars],
        "backgrounds": sorted(backgrounds(after) - backgrounds(before)),
        "awakenings": [
            c["character_id"]
            for c in characters
            if c.get("uncap_cores") and c.get("uncap_version_from") == version
        ],
        "packs": [
            p["id"]
            for p in read(root, "songs/packlist")["packs"]
            if p["id"] not in old_packs and any(s.get("set") == p["id"] for s in after)
        ],
    }
    (root / MANIFEST).write_text(json.dumps(delta, ensure_ascii=False, indent=2) + "\n")
    print(delta)


def partner_name(character, translations, entry):
    """Resolve a Chinese title from a summary entry or a unique base name."""
    if entry is None:
        # Only infer a base name with a unique exact translation key.
        if not character.get("base_character"):
            return None
        matches = [k for k in translations if k.casefold() == character["name"].casefold()]
        if len(matches) != 1:
            return None
        entry = {"name": matches[0]}
    name = entry.get("name") or (entry.get("names") or [None])[0]
    if not name:
        return None
    title = translations.get(name, {}).get("zh-Hans")
    if not title:
        return None
    if variant := entry.get("variant"):
        title += "（" + (translations.get(variant, {}).get("zh-Hans") or variant) + "）"
    return title, entry


def article_title(title):
    """Reject unsupported names before constructing a MediaWiki page."""
    return bool(
        title
        and title.strip() == title
        and len(title.encode()) <= 255
        and not re.search(r"[:#<>|{}\[\]\x00-\x1f]", title)
    )


def articles(root, delta, transition, summary):
    """Yield unambiguous song and partner articles and any required name entry."""
    songs = read(root, "songs/songlist")["songs"]
    translations = read(root, "tl.json")
    counts = Counter(s.get("title_localized", {}).get("en") for s in songs)
    for song in songs:
        sid = song["id"]
        if sid not in delta["songs"]:
            continue
        name = song.get("title_localized", {}).get("en")
        if not name:
            print(f"[review] unnamed song: {sid}")
            continue
        alias = transition.get("sameName", {}).get(name, {}).get(sid)
        title = transition.get("songNameToDisplayName", {}).get(name) or alias or name
        if (counts[name] > 1 and not alias) or not re.fullmatch(r"[\w-]+", sid):
            print(f"[review] ambiguous song: {sid}")
            continue
        text = (
            "{{仅移动版}}\n{{曲目信息|id=ID}}\n\n== 解禁方法 ==\n"
            "{{解禁方法|平台=mobile|id=ID}}\n\n== 曲目定数 ==\n{{曲目定数|id=ID}}"
        )
        yield title, text.replace("=ID", "=" + sid), None
    for char in read(root, "char/characters.json"):
        cid = char["character_id"]
        if cid not in delta["partners"]:
            continue
        resolved = partner_name(char, translations, summary.get(str(cid)))
        if not resolved or not str(cid).isdecimal():
            print(f"[review] unresolved partner: {cid}")
            continue
        title, entry = resolved
        text = (
            "{{仅移动版}}\n{{搭档信息|id=ID|更新版本=vVERSION}}\n\n"
            "== 技能 ==\n{{搭档技能|id=ID}}\n\n"
            "== 搭档分级数据 ==\n{{搭档分级数据|id=ID}}\n\n{{搭档导航}}"
        )
        yield (
            title,
            text.replace("=ID", "=" + str(cid)).replace("vVERSION", "v" + delta["version"]),
            (str(cid), entry),
        )


def category(name):
    """Render the established version category for a song or partner."""
    match = re.fullmatch(r"[Vv](\d+\.\d+\.\d+)添加的(曲目|搭档)", name)
    if match:
        version, kind = match.groups()
        intro = f"本页面是在v{version}版本被添加的曲目的分类页面。\n\n" if kind == "曲目" else ""
        return intro + f"[[分类:{kind}版本]]"


def background_text(bg, filename):
    """Use the uploaded file's actual extension and the original background ID."""
    return (
        f"[[File:{filename}|200px|thumb|right|{bg}]]\n"
        f"本页面是采用{bg}背景的曲目分类页面。\n[[分类:曲目背景]]"
    )


def publish(site, root, delta, dry_run):
    """List all writes first, then create only missing articles and categories."""
    page = sync_wiki.pywikibot.Page
    transition = json.loads(page(site, "Template:Transition.json").text)
    summary_page = page(site, SUMMARY)
    original = summary_page.text
    summary = json.loads(original)
    revision = summary_page.latest_revision_id
    pending = {}
    additions = {}
    candidates = list(articles(root, delta, transition, summary))
    counts = Counter(t.replace("_", " ").casefold() for t, _, _ in candidates)
    for title, text, partner in candidates:
        if not article_title(title) or counts[title.replace("_", " ").casefold()] != 1:
            print(f"[review] unsafe or ambiguous title: {title!r}")
            continue
        target = page(site, title)
        if target.namespace() != 0 or target.site != site:
            print(f"[review] non-article: {title}")
            continue
        if partner and partner[0] not in summary:
            additions[partner[0]] = partner[1]
        if not target.exists():
            pending[title] = text
        else:
            print(f"[skip] {title} already exists")
    for key, kind in (("songs", "曲目"), ("partners", "搭档")):
        if delta[key]:
            name = f"V{delta['version']}添加的{kind}"
            pending["Category:" + name] = category(name)
    if delta["awakenings"]:
        pending[f"Category:V{delta['version']}添加觉醒形态的搭档"] = "[[分类:搭档版本]]"
    for pack in read(root, "songs/packlist")["packs"]:
        if pack["id"] not in delta["packs"]:
            continue
        title = transition.get("packName", {}).get(pack["id"]) or pack.get(
            "name_localized", {}
        ).get("en")
        if not article_title(title) or not page(site, title).exists():
            print(f"[review] missing pack target: {pack['id']}")
            continue
        pending[f"Category:{title}曲包曲目"] = f"#REDIRECT [[{title}]]\n[[Category:曲包曲目]]"
    for bg in delta["backgrounds"]:
        if not re.fullmatch(r"[A-Za-z0-9_-]+", bg):
            print(f"[review] unsupported background: {bg!r}")
            continue
        for ext in ("jpg", "png"):
            filename = "Background " + bg.replace("_", " ") + "." + ext
            if site_has_file(site, filename):
                pending[f"Category:采用{bg}背景的曲目"] = background_text(bg, filename)
                break
        else:
            print(f"[review] missing background file: {bg}")
    pending = {t: body for t, body in pending.items() if not page(site, t).exists()}
    if additions:
        print(f"[plan] {SUMMARY} append {additions}")
    for title, text in pending.items():
        print(f"[plan] {title}\n{text}")
    if dry_run or not (pending or additions):
        return
    sync_wiki.materialize_password_file_from_env()
    site.login()
    sync_wiki.ensure_authenticated(site, "Masertwer")
    if not all(site.has_right(r) for r in ("bot", "edit", "createpage")):
        raise RuntimeError("Release articles require bot, edit and createpage rights")
    message = f"Bot: 补充v{delta['version']}新增内容"
    if additions:
        # Preserve existing whitespace, escaping and key order verbatim.
        extra = json.dumps(additions, ensure_ascii=False, indent="\t")[1:]
        body = original.rstrip()[:-1].rstrip() + ("," if summary else "") + extra
        if json.loads(body) != summary | additions:
            raise ValueError("Unexpected PartnerSummary change")
        edit(site, SUMMARY, body, message, baserevid=revision, nocreate=1)
    for title, text in pending.items():
        try:
            edit(site, title, text, message, createonly=1)
        except sync_wiki.pywikibot.exceptions.APIError as exc:
            if exc.code != "articleexists":
                raise
            print(f"[skip] {title} created concurrently")


def site_has_file(site, filename):
    """Verify the file binary, including shared files and redirects."""
    result = site.simple_request(
        action="query",
        titles="File:" + filename,
        prop="imageinfo",
        iiprop="sha1",
        redirects=True,
        formatversion=2,
    ).submit()
    return bool(result["query"]["pages"][0].get("imageinfo"))


def edit(site, title, text, message, **options):
    """Submit a bot edit with the caller's server-side conflict guard."""
    result = site.simple_request(
        action="edit",
        title=title,
        text=text,
        summary=message,
        token=site.tokens["csrf"],
        bot=1,
        **{"assert": "bot"},
        **options,
    ).submit()
    if result["edit"]["result"] != "Success":
        raise RuntimeError(f"Could not save {title}")
    print(f"[save] {title}")


def main():
    """Prepare, preview or publish the current international release."""
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--prepare", type=Path, metavar="BASELINE")
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    if args.prepare:
        prepare(args.prepare, INTL_OUTPUT)
        return
    if not (INTL_OUTPUT / MANIFEST).exists():
        print("No release manifest yet")
        return
    delta = read(INTL_OUTPUT, MANIFEST)
    if (
        not re.fullmatch(r"\d+\.\d+\.\d+", delta["version"])
        or delta["version"] != (INTL_OUTPUT / "version").read_text().strip()
    ):
        raise ValueError("Release manifest version mismatch")
    site = sync_wiki.pywikibot.Site("arcaea", "arcaea")
    sync_wiki.ensure_api_available(site)
    publish(site, INTL_OUTPUT, delta, args.dry_run)


if __name__ == "__main__":
    main()

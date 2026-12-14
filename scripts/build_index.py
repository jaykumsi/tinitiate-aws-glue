"""Build index.html (the student page) from PySpark_Glue_Docker_Tutorial.md.

The Markdown is the source of truth. Two directives pull in the real files:
    @code <lesson>     the lesson script from pyspark-course/lessons/<lesson>.py
    @output <lesson>   its recorded output from pyspark-course/expected/<lesson>.txt
Refresh the outputs by rerunning the lessons in the container (see README), then:
    python scripts/build_index.py
Styles come from scripts/page_style.css (the Tinitiate data lake course page).
"""
import html
import re
from pathlib import Path

import mistune

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "PySpark_Glue_Docker_Tutorial.md"
PAGE = ROOT / "index.html"
LESSONS = ROOT / "pyspark-course" / "lessons"
EXPECTED = ROOT / "pyspark-course" / "expected"
DOWNLOAD = re.compile(r"\.(csv|py|yaml|txt|properties)$")


def slug(text):
    text = re.sub(r"<[^>]+>", "", html.unescape(text)).lower()
    return re.sub(r"[^a-z0-9]+", "-", text).strip("-")


def expand(markdown):
    def code(m):
        name = m.group(1)
        src = (LESSONS / f"{name}.py").read_text(encoding="utf-8").rstrip()
        return (f"**Code:** [lessons/{name}.py](pyspark-course/lessons/{name}.py)\n\n"
                f"```python\n{src}\n```")

    def output(m):
        name = m.group(1)
        text = (EXPECTED / f"{name}.txt").read_text(encoding="utf-8").strip("\n")
        return f"**Expected output:**\n\n```output\n{text}\n```"

    markdown = re.sub(r"^@code (\S+)$", code, markdown, flags=re.M)
    return re.sub(r"^@output (\S+)$", output, markdown, flags=re.M)


class Renderer(mistune.HTMLRenderer):
    def __init__(self):
        super().__init__(escape=False)
        self.seen = {}

    def heading(self, text, level, **attrs):
        anchor = slug(text)
        n = self.seen.get(anchor, -1) + 1
        self.seen[anchor] = n
        anchor = anchor if n == 0 else f"{anchor}-{n}"
        return f'<h{level} id="{anchor}">{text}</h{level}>\n'

    def block_code(self, code, info=None):
        language = (info or "text").strip().split()[0]
        cls = " out" if language == "output" else ""
        language = "plaintext" if language == "output" else language
        return (f'<div class="code{cls}"><button class="copy" type="button">Copy</button>'
                f'<pre><code class="language-{language}">{mistune.escape(code)}</code></pre></div>\n')

    def link(self, text, url, title=None):
        out = super().link(text, url, title)
        if not re.match(r"[a-z]+:|#", url) and DOWNLOAD.search(url):
            out = out.replace("<a ", "<a download ", 1)
        return out

    def image(self, text, url, title=None):
        return (f'<figure><img src="{url}" alt="{html.escape(text)}" loading="lazy">'
                f'<figcaption>{html.escape(text)}</figcaption></figure>')

    def table(self, text):
        return f'<div class="scroll"><table>\n{text}</table></div>\n'

    def block_quote(self, text):
        return f'<blockquote class="note">\n{text}</blockquote>\n'


EXTRA_CSS = """
article p:has(> figure){margin:0}
article figure{margin:18px 0 24px}
article figure img{display:block;max-width:100%;height:auto;border:1px solid var(--rule);border-radius:8px;cursor:zoom-in;background:#fff}
article figcaption{font-size:13.5px;color:var(--mute);margin-top:8px}
.code.out pre{max-height:520px;overflow:auto;background:#0e0e10;border-left:4px solid var(--accent)}
article td code{overflow-wrap:normal;white-space:nowrap}
"""


def build():
    text = SOURCE.read_text(encoding="utf-8")
    m = re.match(r"# (.+)\n+([^\n]+)\n", text)
    title, lede, body = m.group(1).strip(), m.group(2).strip(), text[m.end():]
    renderer = Renderer()
    article = mistune.create_markdown(renderer=renderer, plugins=["table"])(expand(body))
    toc = "".join(f'<li><a href="#{a}">{re.sub(r"<[^>]+>", "", t)}</a></li>'
                  for a, t in re.findall(r'<h2 id="([^"]+)">(.*?)</h2>', article))
    css = (ROOT / "scripts" / "page_style.css").read_text(encoding="utf-8") + EXTRA_CSS
    lessons = len(list(LESSONS.glob("[0-9][0-9]_*.py")))
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>{html.escape(title)} | Tinitiate AI</title>
<!-- Generated from {SOURCE.name} by scripts/build_index.py: edit the Markdown, then rerun. -->
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@500;600;700&family=Inter:wght@400;500;600&family=JetBrains+Mono:wght@400;500&display=swap" rel="stylesheet">
<style>
{css}
</style>
</head>
<body>
<header class="band strip">
  <div class="brandbar"><img src="images/tinitiate-logo-reversed.png" alt="Tinitiate AI" width="520" height="75"><span>Data Engineering Track · Hands-on Lab Manual</span></div>
  <div class="wrap">
    <div>
      <p class="kicker">PySpark · AWS Glue 5.0 · Docker</p>
      <h1>{html.escape(title)}</h1>
      <p class="lede">{html.escape(lede)}</p>
    </div>
    <div class="figs">
      <div><b>{lessons} lessons</b><span>each runs in under a minute</span></div>
      <div><b>Glue 5.0</b><span>Spark 3.5 · Python 3.11</span></div>
      <div><b>$0</b><span>runs on your laptop</span></div>
      <div><b>Real output</b><span>recorded from every lesson</span></div>
    </div>
  </div>
</header>

<main class="band main">
  <div class="wrap">
    <nav class="rail" aria-label="Contents"><details id="toc" open><summary>Contents</summary><ol>{toc}</ol></details></nav>
    <article>{article.rstrip()}</article>
  </div>
</main>

<footer class="band"><div class="wrap"><img src="images/tinitiate-logo-reversed.png" alt="Tinitiate AI" width="520" height="75"><p><b>Learn. Build. Lead the future.</b><br>Tinitiate AI Academy · Data Engineering Track. The lessons run locally in Docker; nothing is created in AWS.</p><p>© 2026 Tinitiate AI</p></div></footer>

<script>document.querySelectorAll('article figure img').forEach(i=>{{i.title='Open full size';i.addEventListener('click',()=>window.open(i.src,'_blank'))}});</script>
<script src="https://cdnjs.cloudflare.com/ajax/libs/highlight.js/11.9.0/highlight.min.js"></script>
<script>
{{
  try {{ hljs.highlightAll(); }} catch (e) {{}}
  document.querySelectorAll('.copy').forEach(btn => {{
    btn.addEventListener('click', async () => {{
      const text = btn.nextElementSibling.innerText;
      try {{ await navigator.clipboard.writeText(text); btn.textContent = 'Copied'; }}
      catch (e) {{ btn.textContent = 'Select and copy'; }}
      setTimeout(() => {{ btn.textContent = 'Copy'; }}, 1600);
    }});
  }});
  const toc = document.getElementById('toc');
  const narrow = matchMedia('(max-width:900px)');
  const setToc = () => {{ toc.open = !narrow.matches; }};
  setToc(); narrow.addEventListener('change', setToc);
  const links = [...document.querySelectorAll('.rail a')];
  const byId = new Map(links.map(a => [a.getAttribute('href').slice(1), a]));
  const spy = new IntersectionObserver(entries => {{
    entries.forEach(en => {{
      if (en.isIntersecting) {{
        links.forEach(a => a.classList.remove('on'));
        const a = byId.get(en.target.id); if (a) a.classList.add('on');
      }}
    }});
  }}, {{ rootMargin: '0px 0px -75% 0px' }});
  document.querySelectorAll('article h2[id]').forEach(h => spy.observe(h));
}}
</script>
</body>
</html>
"""


if __name__ == "__main__":
    PAGE.write_text(build(), encoding="utf-8", newline="\n")
    print("wrote", PAGE)

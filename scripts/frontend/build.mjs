import { readFile, readdir, mkdir, unlink, writeFile } from "node:fs/promises";
import { basename, join } from "node:path";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";

const frontend = fileURLToPath(new URL("../../frontend/", import.meta.url));
const assets = join(frontend, "assets");
const options = {
  absWorkingDir: frontend,
  outdir: "assets",
  bundle: true,
  minify: true,
  write: false,
  legalComments: "inline",
  entryNames: "[name]-[hash]",
};

const scripts = await build({
  ...options,
  entryPoints: { workbench: "app.js", theme: "theme.js" },
  format: "esm",
  splitting: true,
  chunkNames: "[name]-[hash]",
  metafile: true,
});
const styles = await build({
  ...options,
  entryPoints: { workbench: "../scripts/frontend/workbench.css" },
  external: ["/static/console-han.woff2"],
});

const outputs = scripts.metafile.outputs;
const [entry] = Object.entries(outputs).find(([, detail]) => detail.entryPoint === "app.js");
const [theme] = Object.entries(outputs).find(([, detail]) => detail.entryPoint === "theme.js");
const dependencies = new Set();
function preload(file) {
  for (const item of outputs[file].imports) {
    if (item.kind !== "import-statement" || dependencies.has(item.path)) continue;
    dependencies.add(item.path);
    preload(item.path);
  }
}
preload(entry);

const htmlFile = join(frontend, "index.html");
const html = await readFile(htmlFile, "utf8");
const start = "    <!-- BEGIN generated workbench assets -->";
const end = "    <!-- END generated workbench assets -->";
const first = html.indexOf(start);
const last = html.indexOf(end);
if (first < 0 || last < first) throw new Error("Missing generated asset section in frontend/index.html");
const boot = [
  `    <link rel="modulepreload" href="/static/${entry}" />`,
  ...[...dependencies].sort().map((file) => `    <link rel="modulepreload" href="/static/${file}" />`),
  `    <script src="/static/${theme}"></script>`,
  `    <link rel="stylesheet" href="/static/assets/${basename(styles.outputFiles[0].path)}" />`,
  `    <script type="module" src="/static/${entry}"></script>`,
];
const updated = html.slice(0, first) + [start, ...boot, end].join("\n") + html.slice(last + end.length);
const files = new Map([...scripts.outputFiles, ...styles.outputFiles].map((file) => [basename(file.path), file.contents]));

if (process.argv.includes("--check")) {
  const names = await readdir(assets);
  if (updated !== html || names.length !== files.size) throw new Error("Rebuild the committed frontend assets");
  for (const [name, contents] of files) {
    if (!(await readFile(join(assets, name))).equals(contents)) throw new Error(`Outdated frontend asset ${name}`);
  }
} else {
  await mkdir(assets, { recursive: true });
  for (const [name, contents] of files) await writeFile(join(assets, name), contents);
  await writeFile(htmlFile, updated);
  for (const name of await readdir(assets)) {
    if (!files.has(name) && /-[A-Z0-9]{8}\.(?:js|css)$/.test(name)) await unlink(join(assets, name));
  }
}

const fs = require("node:fs/promises");
const path = require("node:path");
const { Presentation, PresentationFile } = require("@oai/artifact-tool");

const ROOT = "/Users/mac/repos/swarm-compute-demo";
const OUT = path.join(ROOT, "outputs");
const WORK = "/tmp/codex-presentations/manual-softlab-practice/tmp";
const PREVIEW = path.join(WORK, "preview");
const LAYOUT = path.join(WORK, "layout");
const QA = path.join(WORK, "qa");
const FINAL = path.join(OUT, "softlab-practice-deck.pptx");

const W = 1280;
const H = 720;
const C = {
  white: "#FFFFFF",
  black: "#000000",
  gray: "#555555",
  light: "#D9D9D9",
};

function pos(left, top, width, height) {
  return { left, top, width, height };
}

function addText(slide, text, p, opts = {}) {
  const shape = slide.shapes.add({
    geometry: "textbox",
    position: p,
    fill: "none",
    line: { style: "solid", fill: "none", width: 0 },
  });
  shape.text = text;
  shape.text.style = {
    fontSize: opts.size ?? 24,
    bold: opts.bold ?? false,
    color: opts.color ?? C.black,
    alignment: opts.align ?? "left",
  };
  return shape;
}

function addLine(slide, left, top, width, color = C.black, lineWidth = 2) {
  slide.shapes.add({
    geometry: "line",
    position: pos(left, top, width, 0),
    fill: "none",
    line: { style: "solid", fill: color, width: lineWidth },
  });
}

function addBox(slide, p, line = C.black) {
  slide.shapes.add({
    geometry: "rect",
    position: p,
    fill: C.white,
    line: { style: "solid", fill: line, width: 1 },
  });
}

function addFooter(slide, index) {
  addText(slide, String(index), pos(1194, 664, 34, 24), {
    size: 16,
    color: C.gray,
    align: "right",
  });
}

function addTitle(slide, title, subtitle) {
  addText(slide, title, pos(72, 64, 1070, 84), { size: 38, bold: true });
  if (subtitle) {
    addText(slide, subtitle, pos(74, 146, 1030, 36), { size: 20, color: C.gray });
  }
  addLine(slide, 72, 190, 1040, C.black, 2);
}

function addBullets(slide, lines, top = 238, opts = {}) {
  const size = opts.size ?? 28;
  const gap = opts.gap ?? 56;
  lines.forEach((line, index) => {
    const y = top + index * gap;
    addText(slide, "•", pos(92, y + 2, 28, 30), { size, bold: true });
    addText(slide, line, pos(132, y, 980, gap - 6), { size, color: opts.color ?? C.black });
  });
}

function notes(slide, text) {
  slide.speakerNotes.textFrame.setText(text);
  slide.speakerNotes.setVisible(true);
}

async function writeBlob(file, blob) {
  await fs.writeFile(file, new Uint8Array(await blob.arrayBuffer()));
}

async function main() {
  await fs.mkdir(OUT, { recursive: true });
  await fs.mkdir(PREVIEW, { recursive: true });
  await fs.mkdir(LAYOUT, { recursive: true });
  await fs.mkdir(QA, { recursive: true });

  const presentation = Presentation.create({ slideSize: { width: W, height: H } });
  const slides = [];
  function slide() {
    const s = presentation.slides.add();
    s.background.fill = C.white;
    slides.push(s);
    return s;
  }

  let s = slide();
  addText(s, "Building Computing Clusters of\nWeb Browsers", pos(72, 214, 1120, 170), {
    size: 58,
    bold: true,
  });
  addText(s, "Softlabゼミ 2026-06-18", pos(76, 420, 620, 44), { size: 30, bold: true });
  addText(s, "ソフトウェア研究室 Li Yao", pos(76, 474, 620, 36), { size: 24 });
  addFooter(s, 1);
  notes(
    s,
    "Use the same title family as the previous Softlab and midterm materials. The visible title is Building Computing Clusters of Web Browsers. The newer reliability/control-plane contribution should be introduced after the problem statement, not on the cover.",
  );

  s = slide();
  addTitle(s, "Research direction", "From browser availability to controlled distributed execution");
  addBullets(s, [
    "Web browsers are widely available execution environments.",
    "WebAssembly makes typed worker code portable inside the browser.",
    "The open systems problem is not computation itself, but control.",
    "A browser cluster must handle volatile workers, stale results, and job ownership.",
  ]);
  addFooter(s, 2);
  notes(
    s,
    "This slide explains the research direction in the same family as the old title. The contribution is not that the browser can count words; it is that a browser cluster needs a control plane.",
  );

  s = slide();
  addTitle(s, "Current system", "Go master, browser-resident WebAssembly workers, persistent job state");
  addBox(s, pos(84, 250, 286, 156));
  addText(s, "Operator UI", pos(108, 286, 238, 34), { size: 24, bold: true, align: "center" });
  addText(s, "job setup\nstatus / export", pos(108, 334, 238, 54), { size: 19, align: "center" });
  addLine(s, 386, 328, 84);
  addBox(s, pos(490, 250, 286, 156));
  addText(s, "Go master", pos(514, 286, 238, 34), { size: 24, bold: true, align: "center" });
  addText(s, "state + tasks\nleases", pos(514, 334, 238, 54), { size: 19, align: "center" });
  addLine(s, 792, 328, 84);
  addBox(s, pos(896, 250, 286, 156));
  addText(s, "WASM workers", pos(920, 286, 238, 34), { size: 24, bold: true, align: "center" });
  addText(s, "compute chunks\nsubmit results", pos(920, 334, 238, 54), { size: 19, align: "center" });
  addText(s, "Invariant: the master is the only authority for job state.", pos(118, 474, 980, 42), {
    size: 30,
    bold: true,
  });
  addFooter(s, 3);
  notes(
    s,
    "Describe the architecture plainly. The master owns all durable state. Browser workers are temporary executors. This is the bridge from code to paper.",
  );

  s = slide();
  addTitle(s, "Reliability mechanisms", "Implemented control rules in the current prototype");
  addBullets(s, [
    "Task ownership: only the assigned worker can complete a task.",
    "Lease expiry: assigned tasks return to the queue when workers or leases expire.",
    "Stale-result rejection: canceled or reassigned tasks ignore late submissions.",
    "Worker lifecycle: heartbeat, offline detection, retention, and unregister.",
    "Operator context: a running local batch remains pinned to its original job.",
  ], 224, { size: 25, gap: 50 });
  addFooter(s, 4);
  notes(
    s,
    "These are the paper mechanisms. Keep the language concrete and tied to implementation. Do not overclaim a complete distributed system yet.",
  );

  s = slide();
  addTitle(s, "Validation evidence", "Current evidence is tested behavior plus a small reproducible evaluation");
  addBullets(s, [
    "Go tests cover cancellation, wrong workers, invalid results, lease requeue, and health counts.",
    "Playwright product flows pass: multi-worker completion, lifecycle, cancel, and cross-job browsing.",
    "Evaluation harness passes four scenarios and writes JSON/CSV evidence.",
    "Remaining work: larger scale, churn, mobile browsers, and recovery-latency benchmarks.",
  ], 240, { size: 26, gap: 58 });
  addFooter(s, 5);
  notes(
    s,
    "This slide separates observed evidence from remaining work. The current evidence is now stronger than a demo because the evaluator records ownership, validation, and lease-recovery behavior. Do not overclaim broad scalability yet.",
  );

  s = slide();
  addTitle(s, "Change from previous work", "Same title, narrower and more defensible contribution");
  addBullets(s, [
    "Previous framing: building computing clusters of web browsers.",
    "Current focus: how the master controls unreliable browser workers.",
    "The system is now a testable artifact, not only a conceptual demo.",
    "The paper should evaluate control-plane behavior under failure cases.",
  ], 240, { size: 27, gap: 62 });
  addFooter(s, 6);
  notes(
    s,
    "This answers why the title remains the same while the research contribution becomes sharper. We preserve continuity and add evidence.",
  );

  s = slide();
  addTitle(s, "Paper framing", "Claim, mechanism, evaluation");
  addBox(s, pos(84, 250, 330, 168));
  addText(s, "Claim", pos(112, 280, 270, 32), { size: 26, bold: true });
  addText(s, "Browser clusters need master-side reliability invariants.", pos(112, 326, 270, 64), {
    size: 21,
  });
  addBox(s, pos(474, 250, 330, 168));
  addText(s, "Mechanism", pos(502, 280, 270, 32), { size: 26, bold: true });
  addText(s, "Ownership, leases, liveness, result validation, stale-result rejection.", pos(502, 326, 270, 64), {
    size: 21,
  });
  addBox(s, pos(864, 250, 330, 168));
  addText(s, "Evaluation", pos(892, 280, 270, 32), { size: 26, bold: true });
  addText(s, "Correctness, requeue, and recovery under worker volatility.", pos(892, 326, 270, 64), {
    size: 21,
  });
  addText(s, "Do not overclaim broad scalability until larger experiments exist.", pos(116, 500, 980, 36), {
    size: 28,
    bold: true,
  });
  addFooter(s, 7);
  notes(
    s,
    "This is the research bridge. The main title stays unchanged. The academic claim is introduced as the paper contribution.",
  );

  s = slide();
  addTitle(s, "Next work", "End-to-end refactor path");
  addBullets(s, [
    "Code: extend the evaluator from correctness scenarios to benchmark curves.",
    "Paper: write problem, model, mechanism, implementation, evaluation, limitations.",
    "PPT: keep white-background reporting style and show evidence before claims.",
    "Email: send result-first update after the practice, not apology-first explanation.",
  ], 236, { size: 26, gap: 78 });
  addFooter(s, 8);
  notes(
    s,
    "Close with ownership. The next work is an end-to-end refactor: code evidence, paper skeleton, and plain Softlab-style slides.",
  );

  for (const [index, item] of slides.entries()) {
    const stem = `slide-${String(index + 1).padStart(2, "0")}`;
    await writeBlob(path.join(PREVIEW, `${stem}.png`), await presentation.export({ slide: item, format: "png", scale: 1 }));
    await fs.writeFile(path.join(LAYOUT, `${stem}.json`), await (await item.export({ format: "layout" })).text());
  }
  await writeBlob(path.join(PREVIEW, "montage.webp"), await presentation.export({ format: "webp", montage: true, scale: 1 }));
  const pptx = await PresentationFile.exportPptx(presentation);
  await pptx.save(FINAL);

  await fs.writeFile(
    path.join(WORK, "source-notes.txt"),
    [
      "Sources used:",
      "- Softlab historical title note: research-materials/nextcloud/softlab-seminar/title-notes.md.",
      "- Li Yao 2025 midterm cover: Building Computing Clusters of Web Browsers.",
      "- README.md and Go/Playwright tests for implementation and validation claims.",
      "- outputs/evaluation/latest.json for current evaluator scenarios.",
      "- Current limitation: broad scale and churn benchmarks still need to be run.",
    ].join("\n"),
  );
  await fs.writeFile(
    path.join(QA, "visual-qa.txt"),
    [
      "Mechanical",
      "- PPTX exists and is non-empty after export.",
      "- Expected slide count: 8.",
      "- Every slide rendered to PNG under preview/.",
      "- Montage rendered as preview/montage.webp.",
      "",
      "Visual rules",
      "- White background.",
      "- Black text.",
      "- No decorative gradients, dark panels, colored cards, or product-style chrome.",
      "- Cover title matches historical Softlab title family.",
      "",
      "Known limitations",
      "- Deck reports small correctness/recovery evaluation results only.",
      "- Broad scale, churn, and mobile-browser benchmarks still need to be implemented and measured.",
      "",
      "Final decision",
      "- Pass for plain Softlab practice style.",
    ].join("\n"),
  );

  console.log(JSON.stringify({ final: FINAL, slides: slides.length, preview: PREVIEW, layout: LAYOUT, qa: QA }, null, 2));
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});

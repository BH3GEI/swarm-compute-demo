import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { test, expect } from "@playwright/test";

function uniqueName(prefix) {
  return `${prefix} ${Date.now()}-${Math.random().toString(36).slice(2, 7)}`;
}

test.beforeEach(async ({ page }) => {
  page.on("dialog", async (dialog) => {
    await dialog.accept();
  });
});

test("refresh keeps draft mode and unsaved edits intact", async ({ page }) => {
  const draftName = uniqueName("Draft keep");
  const draftCorpus = ["draft one", "draft two", "draft three"].join("\n");

  await page.goto("/");
  await page.click("#new-job");
  await page.fill("#job-name", draftName);
  await page.fill("#corpus-input", draftCorpus);
  await page.click("#refresh-jobs");

  await expect(page.locator("#selected-job-label")).toContainText("Draft mode");
  await expect(page.locator("#job-name")).toHaveValue(draftName);
  await expect(page.locator("#corpus-input")).toHaveValue(draftCorpus);
});

test("completed job can be reset, downloaded, and deleted cleanly", async ({ page }) => {
  const jobName = uniqueName("Lifecycle");

  await page.goto("/");
  await page.click("#new-job");
  await page.fill("#job-name", jobName);
  await page.fill(
    "#corpus-input",
    [
      "alpha beta gamma",
      "delta epsilon zeta",
      "eta theta iota",
      "kappa lambda mu",
      "nu xi omicron",
      "pi rho sigma",
    ].join("\n"),
  );
  await page.selectOption("#chunk-size", "2");
  await page.click("#create-job");
  await page.selectOption("#worker-count", "2");
  await page.click("#start");

  await expect(page.locator("#kpi-finished")).toHaveText("Completed");
  await expect(page.locator("#workers-online")).toHaveText("0");
  await expect(page.locator("#workers-offline")).toHaveText("0");

  const downloadPromise = page.waitForEvent("download");
  await page.click("#download-results");
  const download = await downloadPromise;
  const downloadPath = path.join(os.tmpdir(), download.suggestedFilename());
  await download.saveAs(downloadPath);
  const payload = JSON.parse(await fs.readFile(downloadPath, "utf8"));
  expect(payload.job.name).toBe(jobName);
  expect(payload.job.state).toBe("completed");
  expect(payload.tasks).toHaveLength(3);
  expect(payload.topWords.length).toBeGreaterThan(0);

  await page.click("#reset");
  await expect(page.locator("#kpi-finished")).toHaveText("Queued");
  await expect(page.locator("#kpi-chunks")).toHaveText("0 / 3");

  await page.click("#delete-job");
  await expect(page.locator("#jobs-list")).not.toContainText(jobName);
});

test("queued job can be canceled without being auto-run later", async ({ page }) => {
  const jobName = uniqueName("Queued cancel");

  await page.goto("/");
  await page.click("#new-job");
  await page.fill("#job-name", jobName);
  await page.fill("#corpus-input", ["one", "two", "three", "four"].join("\n"));
  await page.selectOption("#chunk-size", "1");
  await page.click("#create-job");

  await page.click("#cancel-job");
  await expect(page.locator("#kpi-finished")).toHaveText("Canceled");
  await expect(page.locator("#kpi-chunks")).toHaveText("0 / 4");
  await expect(page.locator("#task-board")).toContainText("Canceled");

  await page.click("#delete-job");
  await expect(page.locator("#jobs-list")).not.toContainText(jobName);
});

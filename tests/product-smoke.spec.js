import { test, expect } from "@playwright/test";

test("can rebuild corpus and complete a multi-worker run", async ({ page }) => {
  await page.goto("/");

  await page.click("#new-job");
  await page.fill("#job-name", "Playwright product smoke");
  await page.fill(
    "#corpus-input",
    [
      "alpha beta gamma",
      "alpha beta",
      "gamma delta",
      "alpha alpha",
      "browser worker native",
      "worker native",
    ].join("\n"),
  );

  await page.selectOption("#chunk-size", "2");
  await page.click("#create-job");
  await page.selectOption("#worker-count", "3");
  await page.click("#start");

  await expect(page.locator("#kpi-finished")).toHaveText("Completed");
  await expect(page.locator("#kpi-workers")).toHaveText("3");
  await expect(page.locator("#kpi-chunks")).toHaveText("3 / 3");
  await expect(page.locator("#top-words")).toContainText("alpha");
  await expect(page.locator("#top-words")).toContainText("worker");
  await expect(page.locator("#selected-job-label")).toContainText("Playwright product smoke");
});

test("keeps the active batch pinned to its original job when browsing other jobs", async ({ page }) => {
  const suffix = Date.now();
  const longRunName = `Long running batch ${suffix}`;
  const secondaryName = `Secondary view ${suffix}`;

  await page.goto("/");

  await page.click("#new-job");
  await page.fill("#job-name", longRunName);
  await page.fill(
    "#corpus-input",
    Array.from({ length: 36 }, (_, index) => `alpha line ${index + 1}`).join("\n"),
  );
  await page.selectOption("#chunk-size", "1");
  await page.click("#create-job");

  await page.click("#new-job");
  await page.fill("#job-name", secondaryName);
  await page.fill("#corpus-input", ["beta one", "beta two", "beta three"].join("\n"));
  await page.selectOption("#chunk-size", "3");
  await page.click("#create-job");

  await page.getByRole("button", { name: new RegExp(longRunName, "i") }).click();
  await page.selectOption("#worker-count", "1");
  await page.click("#start");

  await page.getByRole("button", { name: new RegExp(secondaryName, "i") }).click();
  await expect(page.locator("#selected-job-label")).toContainText(secondaryName);
  await expect(page.locator("#worker-label")).toContainText(`Local batch is still running on ${longRunName}`);

  await page.getByRole("button", { name: new RegExp(longRunName, "i") }).click();
  await expect(page.locator("#kpi-finished")).toHaveText("Completed", { timeout: 15000 });
  await expect(page.locator("#kpi-chunks")).toHaveText("36 / 36", { timeout: 15000 });
});

import { defineConfig } from "@playwright/test";

export default defineConfig({
  testDir: "./tests",
  timeout: 30000,
  use: {
    baseURL: process.env.BASE_URL || "http://127.0.0.1:8080",
    channel: process.env.CI ? undefined : "chrome",
    headless: true,
  },
});

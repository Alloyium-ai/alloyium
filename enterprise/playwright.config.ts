import { defineConfig } from "@playwright/test"
export default defineConfig({
  testDir: "test",
  testMatch: "*.spec.ts",
  workers: 1,
  timeout: 90000,
  use: {
    baseURL: process.env.TEST_ORIGIN ?? "http://localhost:8080",
    launchOptions: {
      executablePath: process.env.CHROME_PATH,
      args: ["--disable-gpu"],
    },
    trace: "off",
    screenshot: "off",
    video: "off",
  },
})

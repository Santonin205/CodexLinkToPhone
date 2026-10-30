import { createRequire } from "node:module";

// Use the shared installation instead of downloading project-local copies.
const requireShared = createRequire("E:/Playwright/cli/package.json");
const { chromium, firefox, webkit } = requireShared("./api.cjs");

export { chromium, firefox, webkit };

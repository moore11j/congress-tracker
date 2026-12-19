import { readFileSync } from "node:fs";
import test from "node:test";
import assert from "node:assert/strict";

test("top navigation keeps Leaderboards available without loading its dynamic dashboard in advance", () => {
  const nav = readFileSync("components/AppTopNav.tsx", "utf8");
  assert.match(nav, /href: "\/leaderboards", label: "Leaderboards"/);
  assert.match(nav, /const navLink = \(\s*<Link\s+key=\{link.href\}\s+href=\{link.href\}\s+prefetch=\{false\}/);
  assert.doesNotMatch(nav, /router\.prefetch\(/);
  const page = readFileSync("app/leaderboards/page.tsx", "utf8");
  assert.match(page, /token\s*\? await getLeaderboardDashboard\(\{ authToken: token/);
  assert.match(page, /: await getLeaderboardPreview\(/);
});

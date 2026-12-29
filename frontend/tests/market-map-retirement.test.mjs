import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";

test("retired map bookmarks return Gone without reintroducing a public page", () => {
  for (const file of ["app/market-pressure/page.tsx", "components/market-pressure/MarketPressureMapClient.tsx", "lib/marketPressure.ts"]) {
    assert.equal(fs.existsSync(file), false, file);
  }
  const middleware = fs.readFileSync("middleware.ts", "utf8");
  assert.match(middleware, /pathname === "\/market-pressure"[\s\S]*?return withNoindex\(new NextResponse\([^;]*status: 410/);
  for (const file of ["lib/seoLandingPages.ts", "lib/commercialFeaturePages.ts", "app/pricing/page.tsx"]) {
    assert.doesNotMatch(fs.readFileSync(file, "utf8"), /market[-_ ]pressure|pressure map/i, file);
  }
});

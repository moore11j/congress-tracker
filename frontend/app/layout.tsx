import type { ReactNode } from "react";
import { Suspense } from "react";
import type { Metadata, Viewport } from "next";
import Link from "next/link";
import { headers } from "next/headers";
import { AccountNav } from "@/components/auth/AccountNav";
import { AppTopNav } from "@/components/AppTopNav";
import { AppVersionRefresh } from "@/components/AppVersionRefresh";
import { CookieConsentManager } from "@/components/CookieConsentManager";
import { GlobalSearch } from "@/components/GlobalSearch";
import { PageAnalyticsTracker } from "@/components/PageAnalyticsTracker";
import { WalnutBrandMark } from "@/components/WalnutBrandMark";
import { appVersion } from "@/lib/appVersion";
import { WALNUT_MARKETING_DESCRIPTION, WALNUT_MARKETING_TITLE, WALNUT_MARKETING_URL } from "@/lib/marketingMetadata";
import "./globals.css";

export const metadata: Metadata = {
  metadataBase: new URL(WALNUT_MARKETING_URL),
  title: WALNUT_MARKETING_TITLE,
  description: WALNUT_MARKETING_DESCRIPTION,
  icons: {
    icon: "/favicon.ico",
    apple: "/apple-touch-icon.png",
  },
};

export const viewport: Viewport = {
  width: "device-width",
  initialScale: 1,
  viewportFit: "cover",
};

import { FoundingBanner } from "@/components/billing/FoundingMember";

export default async function RootLayout({ children }: { children: ReactNode }) {
  const requestHeaders = await headers();
  const isPublicLanding = requestHeaders.get("x-walnut-public-landing") === "1";
  const version = appVersion();

  if (isPublicLanding) {
    return (
      <html lang="en" className="h-full">
        <head />
        <body className="min-h-full">
          {children}
          <AppVersionRefresh version={version} />
          <Suspense fallback={null}><PageAnalyticsTracker /></Suspense>
          <CookieConsentManager />
        </body>
      </html>
    );
  }

  return (
    <html lang="en" className="h-full">
      <head />
      <body className="min-h-full">
        <div className="relative min-h-screen min-w-0 max-w-full">
          <div className="absolute inset-0 -z-10 bg-[radial-gradient(circle_at_top,_rgba(14,116,144,0.08),_transparent_42%),radial-gradient(circle_at_20%_18%,_rgba(15,23,42,0.26),_transparent_36%),linear-gradient(180deg,_rgba(6,13,24,0.8),_rgba(2,6,23,1))]" />
          <header className="relative z-[1000] border-b border-white/10 bg-slate-950/80 backdrop-blur">
            <div className="flex w-full min-w-0 flex-wrap items-center justify-between gap-x-3 gap-y-2 px-4 py-2 sm:px-6 lg:flex-nowrap lg:gap-x-6 lg:gap-y-1 lg:px-8 lg:py-2.5 xl:gap-x-8 2xl:px-10">
              <Link href="https://walnutmarkets.com" prefetch={false} className="group flex min-w-0 shrink-0 items-center gap-2 rounded-xl pr-2 text-lg font-semibold">
                <WalnutBrandMark className="relative flex h-6 w-6 shrink-0 items-center justify-center rounded-lg border border-emerald-300/30 bg-slate-950 shadow-[0_0_20px_rgba(16,185,129,0.16)]" svgClassName="h-[18px] w-[18px] overflow-visible" />
                <span className="leading-none">
                  <span className="block whitespace-nowrap text-[0.95rem] font-semibold text-white">
                    Walnut
                  </span>
                  <span className="mt-0.5 block whitespace-nowrap text-[0.62rem] font-medium text-emerald-200/80">
                    Market Terminal
                  </span>
                </span>
              </Link>
              <AppTopNav />
              <div className="order-2 shrink-0 lg:order-none">
                <GlobalSearch />
              </div>
              <div className="order-2 min-w-0 shrink lg:order-none lg:shrink-0">
                <AccountNav />
              </div>
            </div>
          </header>
          <Suspense fallback={null}><PageAnalyticsTracker /></Suspense>
          <FoundingBanner />
          <main className="relative z-0 w-full min-w-0 px-4 py-1.5 sm:px-6 lg:px-8 2xl:px-10">{children}</main>
          <footer className="mt-8 border-t border-white/10 px-4 py-6 text-sm text-slate-400 sm:px-6 lg:px-8">
            <nav aria-label="Public research directories" className="flex flex-wrap gap-x-5 gap-y-3">
              <Link href="/explore" prefetch={false} className="hover:text-white">Explore research</Link>
              <Link href="/explore/stocks" prefetch={false} className="hover:text-white">Stocks</Link>
              <Link href="/explore/members" prefetch={false} className="hover:text-white">Congress members</Link>
              <Link href="/explore/insiders" prefetch={false} className="hover:text-white">Insiders</Link>
              <Link href="/explore/institutions" prefetch={false} className="hover:text-white">Institutions</Link>
              <Link href="/explore/departments" prefetch={false} className="hover:text-white">Government agencies</Link>
              <a href="https://walnutmarkets.com/research" className="hover:text-white">Research briefs</a>
            </nav>
          </footer>
        </div>
        <AppVersionRefresh version={version} />
        <CookieConsentManager />
      </body>
    </html>
  );
}

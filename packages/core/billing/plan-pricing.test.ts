import { describe, expect, it } from "vitest";
import type { WorkspaceSubscriptionPrices } from "../types";
import {
  availablePaidPlans,
  isFlatRatePlan,
  isPaidPlan,
  isScaleCheaperThan,
  planMonthlyTotalMinorAmount,
  planTotalMinorAmount,
  recommendedFeaturedPlan,
} from "./plan-pricing";

const pricesWithScale: WorkspaceSubscriptionPrices = {
  pro: {
    month: { currency: "usd", unitAmount: 1500, interval: "month", intervalCount: 1 },
    year: { currency: "usd", unitAmount: 14400, interval: "year", intervalCount: 1 },
  },
  business: {
    month: { currency: "usd", unitAmount: 3000, interval: "month", intervalCount: 1 },
    year: { currency: "usd", unitAmount: 28800, interval: "year", intervalCount: 1 },
  },
  scale: {
    month: { currency: "usd", unitAmount: 37500, interval: "month", intervalCount: 1 },
    year: { currency: "usd", unitAmount: 358800, interval: "year", intervalCount: 1 },
  },
  autopilotAddon: null,
  launchDiscount: null,
  planLimits: null,
};

const pricesWithoutScale: WorkspaceSubscriptionPrices = {
  ...pricesWithScale,
  scale: null,
};

describe("plan-pricing", () => {
  it("identifies paid and flat-rate plans", () => {
    expect(isPaidPlan("pro")).toBe(true);
    expect(isPaidPlan("business")).toBe(true);
    expect(isPaidPlan("scale")).toBe(true);
    expect(isPaidPlan("free")).toBe(false);
    expect(isFlatRatePlan("scale")).toBe(true);
    expect(isFlatRatePlan("business")).toBe(false);
    expect(availablePaidPlans(pricesWithScale)).toEqual(["pro", "business", "scale"]);
    expect(availablePaidPlans(pricesWithoutScale)).toEqual(["pro", "business"]);
  });

  it("computes per-seat totals and flat Scale totals", () => {
    expect(planMonthlyTotalMinorAmount("pro", pricesWithScale, "year", 30)).toEqual({
      amount: 36000,
      currency: "usd",
    });
    expect(planMonthlyTotalMinorAmount("business", pricesWithScale, "year", 30)).toEqual({
      amount: 72000,
      currency: "usd",
    });
    expect(planMonthlyTotalMinorAmount("scale", pricesWithScale, "year", 30)).toEqual({
      amount: 29900,
      currency: "usd",
    });
    expect(planTotalMinorAmount("scale", pricesWithScale, "year", 100)).toEqual({
      amount: 358800,
      currency: "usd",
    });
  });

  it("compares computed totals without hardcoded seat cutoffs", () => {
    // Business: 12 seats ($288/mo yr, $360/mo mo) -> Business cheaper; 13 seats ($312/mo yr, $390/mo mo) -> Scale cheaper.
    expect(isScaleCheaperThan("business", pricesWithScale, "year", 12)).toBe(false);
    expect(isScaleCheaperThan("business", pricesWithScale, "year", 13)).toBe(true);
    expect(isScaleCheaperThan("business", pricesWithScale, "month", 12)).toBe(false);
    expect(isScaleCheaperThan("business", pricesWithScale, "month", 13)).toBe(true);

    // Pro: yearly 25 seats = $300 > $299 (Scale cheaper); monthly 25 seats = $375 == $375 (not strictly cheaper), 26 seats = $390 > $375.
    expect(isScaleCheaperThan("pro", pricesWithScale, "year", 24)).toBe(false);
    expect(isScaleCheaperThan("pro", pricesWithScale, "year", 25)).toBe(true);
    expect(isScaleCheaperThan("pro", pricesWithScale, "month", 25)).toBe(false);
    expect(isScaleCheaperThan("pro", pricesWithScale, "month", 26)).toBe(true);

    // Without Scale configured, never recommends Scale.
    expect(isScaleCheaperThan("business", pricesWithoutScale, "year", 50)).toBe(false);
    expect(recommendedFeaturedPlan(pricesWithoutScale, "year", 50)).toBe("business");
  });

  it("recommends Business by default and switches to Scale when cheaper than Business", () => {
    expect(recommendedFeaturedPlan(pricesWithScale, "year", 1)).toBe("business");
    expect(recommendedFeaturedPlan(pricesWithScale, "year", 12)).toBe("business");
    expect(recommendedFeaturedPlan(pricesWithScale, "year", 13)).toBe("scale");
    expect(recommendedFeaturedPlan(pricesWithScale, "year", 31)).toBe("scale");
    expect(recommendedFeaturedPlan(pricesWithScale, "month", 12)).toBe("business");
    expect(recommendedFeaturedPlan(pricesWithScale, "month", 13)).toBe("scale");
  });
});

import { fileURLToPath } from "node:url";

import { expect, test, type Locator, type Page } from "@playwright/test";

import { login } from "./helpers";
import { users } from "./seed";

const watch = "/w/brauereiwesen/1";
const mediaPath = "/test-audio-vod/";
const toggle = (page: Page) => page.getByRole("button", { name: "Audio only", exact: true });
const single = (page: Page) => page.getByTestId("watch-player").locator("audio, video");
const primary = (page: Page) => page.getByTestId("split-presentation").locator("video");
const camera = (page: Page) => page.getByTestId("split-camera").locator("video");
const time = (media: Locator) => media.evaluate((m: HTMLMediaElement) => m.currentTime);
const settings = (media: Locator) => media.evaluate((m: HTMLMediaElement) => ({
  paused: m.paused, rate: m.playbackRate, volume: m.volume, muted: m.muted,
}));

// Each eight-second segment flashes white and plays a tone from 3s to 4s.
// audio.ts contains the same AAC packets as video.ts. Repeating the pair across
// discontinuities gives us a seek beyond the player's preload buffer.
const playlist = [
  "#EXTM3U", "#EXT-X-VERSION:3", "#EXT-X-TARGETDURATION:8", "#EXT-X-PLAYLIST-TYPE:VOD",
  ...Array.from({ length: 12 }, (_, i) => `${i ? "#EXT-X-DISCONTINUITY\n" : ""}#EXTINF:8,\n${i}.ts`),
  "#EXT-X-ENDLIST",
].join("\n");

async function recordings(page: Page) {
  const segments: string[] = [];
  await page.route("**/api/v2/streams/brauereiwesen/1/watch", async (route) => {
    const response = await route.fetch();
    const data = await response.json();
    data.startOffset = 2;
    data.endOffset = 90;
    data.stream.duration = 96;
    for (const view of data.views) {
      const source = view.kind.replace("WATCH_VIEW_KIND_", "").toLowerCase();
      view.playlistUrl = `${mediaPath}${source}/video/index.m3u8`;
      view.audioPlaylistUrl = source === "combined" ? undefined : `${mediaPath}${source}/audio/index.m3u8`;
    }
    await route.fulfill({ response, json: data });
  });
  await page.route(`**${mediaPath}**`, (route) => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith(".m3u8")) return route.fulfill({ contentType: "application/vnd.apple.mpegurl", body: playlist });
    segments.push(path.slice(mediaPath.length));
    const file = path.includes("/audio/") ? "audio.ts" : "video.ts";
    return route.fulfill({ contentType: "video/mp2t", path: fileURLToPath(new URL(`./fixtures/hls/cue/${file}`, import.meta.url)) });
  });
  return segments;
}

test("switches a paused, clipped recording by keyboard and stops fetching video", async ({ page }) => {
  const segments = await recordings(page);
  await page.goto(`${watch}/CAM?t=1.5`);
  const player = single(page);
  await expect.poll(() => time(player)).toBeCloseTo(3.5, 1);
  await player.evaluate((m: HTMLMediaElement) => {
    m.playbackRate = 1.5;
    m.volume = 0.35;
    m.muted = true;
  });
  const beforeSwitch = await settings(player);
  await toggle(page).press("Space");
  await expect(toggle(page)).toHaveAttribute("aria-pressed", "true");
  await expect(page.locator("video")).toHaveCount(0);
  await expect.poll(() => time(player)).toBeCloseTo(3.5, 1);
  expect(await settings(player)).toEqual(beforeSwitch);

  const beforeSeek = segments.length;
  await page.keyboard.press("8");
  await expect.poll(() => time(player)).toBeCloseTo(72.4, 0);
  await expect.poll(() => segments).toContain("camera/audio/9.ts");
  expect(segments.slice(beforeSeek).every((s) => s.startsWith("camera/audio/"))).toBe(true);

  await toggle(page).press("Enter");
  await expect(toggle(page)).toHaveAttribute("aria-pressed", "false");
  await expect(page.locator("video")).toHaveCount(1);
  await expect.poll(() => time(player)).toBeCloseTo(72.4, 0);
  expect(await settings(player)).toEqual(beforeSwitch);
});

test("returns from presentation audio to two synchronized, playing split views", async ({ page }) => {
  const segments = await recordings(page);
  await page.goto(`${watch}/SPLIT?t=13`);
  await expect.poll(() => time(primary(page))).toBeCloseTo(15, 1);
  await primary(page).evaluate((m: HTMLVideoElement) => {
    m.volume = 0.4;
    m.playbackRate = 1.25;
  });
  await page.getByTestId("split-presentation").locator(".vjs-big-play-button").click();
  await expect.poll(() => time(primary(page))).toBeGreaterThan(15.2);
  const beforeSwitch = await settings(primary(page));
  await toggle(page).click();
  await expect(page.getByTestId("split-view")).toHaveCount(0);
  await expect(page.locator("video")).toHaveCount(0);
  const audio = single(page);
  await expect.poll(() => time(audio)).toBeGreaterThan(15.5);
  expect(await settings(audio)).toEqual(beforeSwitch);
  expect(segments.some((s) => s.startsWith("presentation/audio/"))).toBe(true);
  expect(segments.some((s) => s.startsWith("camera/audio/"))).toBe(false);

  const position = await time(audio);
  await toggle(page).click();
  await expect(page.locator("video")).toHaveCount(2);
  await expect.poll(() => time(primary(page))).toBeGreaterThanOrEqual(position - 0.1);
  await expect.poll(() => camera(page).evaluate((m: HTMLMediaElement) => !m.paused && m.muted)).toBe(true);
  await expect.poll(async () => Math.abs(await time(primary(page)) - await time(camera(page)))).toBeLessThan(0.5);
  expect(await settings(primary(page))).toEqual(beforeSwitch);
});

test("saves audio progress on the recording clock and marks the clip watched at its end", async ({ page }) => {
  await recordings(page);
  const reports: { progress: number; watched?: boolean }[] = [];
  await page.route("**/api/v2/progress/1", (route) => {
    reports.push(route.request().postDataJSON());
    return route.fulfill({ json: {} });
  });
  await login(page, users.studi3, `${watch}/CAM?t=1.5`);
  const player = single(page);
  await expect.poll(() => time(player)).toBeCloseTo(3.5, 1);
  await toggle(page).click();
  await expect.poll(() => time(player)).toBeCloseTo(3.5, 1);
  await page.locator(".vjs-play-control:visible").click();
  await expect.poll(() => time(player)).toBeGreaterThan(3.6);
  await page.keyboard.press("5");
  await expect.poll(() => time(player)).toBeGreaterThanOrEqual(46);
  await page.keyboard.press("k");
  const stopped = await time(player);
  await expect.poll(() => reports.at(-1)?.progress).toBeCloseTo(stopped / 96, 2);
  await page.keyboard.press("End");
  await expect.poll(() => reports.some((r) => r.watched && r.progress === 1)).toBe(true);
  await expect.poll(() => time(player)).toBeCloseTo(90, 1);
});

test("keeps the last video position when audio is cancelled or unavailable", async ({ page }) => {
  await recordings(page);
  await page.goto(`${watch}/CAM?t=17`);
  const player = single(page);
  await expect.poll(() => time(player)).toBeCloseTo(19, 1);
  let release!: () => void;
  const pending = new Promise<void>((resolve) => { release = resolve; });
  const manifest = "**/camera/audio/index.m3u8";
  await page.route(manifest, async (route) => {
    await pending;
    await route.fulfill({ status: 404, body: "" });
  });
  try {
    await Promise.all([page.waitForRequest(manifest), toggle(page).click()]);
    await toggle(page).click();
    await expect.poll(() => time(player)).toBeCloseTo(19, 1);
  } finally {
    release();
  }
  await toggle(page).click();
  await expect(page.getByText("Audio only is unavailable. Switched back to video.")).toBeVisible({ timeout: 15_000 });
  await expect(toggle(page)).toHaveAttribute("aria-pressed", "false");
  await expect.poll(() => time(player)).toBeCloseTo(19, 1);
  await expect(page.locator("video")).toHaveCount(1);
});

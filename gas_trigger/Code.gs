/**
 * Cosmic Liquidity Monitor — Google Apps Script 4-Shift Cloud Dispatcher
 *
 * Repository: prashantkumar564t-sudo/cosmic-liquidity-monitor
 * Workflow:   .github/workflows/cosmic_evening_collector.yml
 *
 * Daily Schedule (Asia/Kolkata / IST):
 *   1. 05:30 IST (shift1_0530) — Asia Early / Pre-Market Liquidity
 *   2. 11:30 IST (shift2_1130) — Asian Midday / European Pre-Open
 *   3. 17:00 IST (shift3_1700) — Delta Daily Settlement Window
 *   4. 23:30 IST (shift4_2330) — US Regular Session / High-Beta Evening
 *
 * Budget & Duration:
 *   4 shifts x 5 hours (300 min) = 20 hours/day cloud collection.
 *   Leaves ~1 hour handover/upload buffer before GitHub's 360-minute hard cutoff.
 *
 * Script Properties required (Project Settings -> Script Properties):
 *   - GITHUB_PAT : GitHub Fine-grained PAT with Actions: Read & Write
 */

const GITHUB_REPO = "prashantkumar564t-sudo/cosmic-liquidity-monitor";
const WORKFLOW_FILE = "cosmic_evening_collector.yml";
const TIMEZONE = "Asia/Kolkata";
const DEFAULT_DURATION_MINUTES = "300";
const DEFAULT_UNDERLYING = "BTC,ETH";
const MAX_DISPATCH_RETRIES = 3;
const RETRY_BACKOFF_MS = [2000, 5000];

const SHIFT_SCHEDULES = [
  { handler: "shift1_0530", shiftName: "05:30_IST", hour: 5, minute: 30 },
  { handler: "shift2_1130", shiftName: "11:30_IST", hour: 11, minute: 30 },
  { handler: "shift3_1700", shiftName: "17:00_IST", hour: 17, minute: 0 },
  { handler: "shift4_2330", shiftName: "23:30_IST", hour: 23, minute: 30 },
];

const MANAGED_HANDLERS = [
  "triggerCosmicEveningRun",
  "shift1_0530",
  "shift2_1130",
  "shift3_1700",
  "shift4_2330",
];

/**
 * Dispatches GitHub Actions workflow via workflow_dispatch with retries on 429/5xx/network errors.
 *
 * @param {string} shiftName Shift identifier (e.g., "05:30_IST", "17:00_IST", "manual")
 * @param {string=} durationMinutes Collection duration in minutes (default "300")
 * @param {string=} underlying Comma-separated underlyings (default "BTC,ETH")
 * @return {Object} Dispatch result summary
 */
function dispatchCosmicShift(shiftName, durationMinutes, underlying) {
  const props = PropertiesService.getScriptProperties();
  const pat = props.getProperty("GITHUB_PAT") || props.getProperty("GITHUB_TOKEN");

  if (!pat) {
    throw new Error(
      "Missing 'GITHUB_PAT' in Script Properties! Please add GITHUB_PAT in Project Settings > Script Properties."
    );
  }

  const label = shiftName || "manual";
  const duration = String(durationMinutes || DEFAULT_DURATION_MINUTES);
  const assets = String(underlying || DEFAULT_UNDERLYING);
  const url = `https://api.github.com/repos/${GITHUB_REPO}/actions/workflows/${WORKFLOW_FILE}/dispatches`;

  const payload = {
    ref: "main",
    inputs: {
      duration_minutes: duration,
      underlying: assets,
      shift_name: label,
    },
  };

  const options = {
    method: "post",
    contentType: "application/json",
    headers: {
      Authorization: `Bearer ${pat}`,
      Accept: "application/vnd.github+json",
      "X-GitHub-Api-Version": "2022-11-28",
      "User-Agent": "Google-Apps-Script-Cosmic-Trigger",
    },
    payload: JSON.stringify(payload),
    muteHttpExceptions: true,
  };

  let lastError = null;
  for (let attempt = 1; attempt <= MAX_DISPATCH_RETRIES; attempt++) {
    const istNow = Utilities.formatDate(new Date(), TIMEZONE, "yyyy-MM-dd HH:mm:ss z");
    Logger.log(
      `[DISPATCH] attempt=${attempt}/${MAX_DISPATCH_RETRIES} | ist=${istNow} | ` +
        `workflow=${WORKFLOW_FILE} | shift=${label} | duration=${duration}m | underlying=${assets}`
    );
    try {
      const response = UrlFetchApp.fetch(url, options);
      const code = response.getResponseCode();
      const body = response.getContentText();

      if (code === 204) {
        Logger.log(`[OK] Dispatched shift=${label} (${duration}m) on attempt ${attempt} (HTTP 204).`);
        return { success: true, status: 204, attempt: attempt, shift_name: label, duration_minutes: duration };
      }

      lastError = `HTTP ${code} - ${body}`;
      Logger.log(`[ERR] Dispatch attempt ${attempt} failed: ${lastError}`);
      const isRetryable = code === 429 || code >= 500;
      if (!isRetryable || attempt === MAX_DISPATCH_RETRIES) {
        throw new Error(`GitHub API Error (${code}): ${body}`);
      }
    } catch (err) {
      lastError = err && err.message ? err.message : String(err);
      Logger.log(`[ERR] Dispatch exception on attempt ${attempt}: ${lastError}`);
      if (attempt === MAX_DISPATCH_RETRIES) {
        throw err;
      }
    }
    Utilities.sleep(RETRY_BACKOFF_MS[Math.min(attempt - 1, RETRY_BACKOFF_MS.length - 1)]);
  }

  throw new Error(`Failed after ${MAX_DISPATCH_RETRIES} attempts: ${lastError}`);
}

/**
 * Individual Shift Handlers (Triggered by Apps Script Time-Driven Triggers in Asia/Kolkata)
 */
function shift1_0530() {
  return dispatchCosmicShift("05:30_IST", DEFAULT_DURATION_MINUTES, DEFAULT_UNDERLYING);
}

function shift2_1130() {
  return dispatchCosmicShift("11:30_IST", DEFAULT_DURATION_MINUTES, DEFAULT_UNDERLYING);
}

function shift3_1700() {
  return dispatchCosmicShift("17:00_IST", DEFAULT_DURATION_MINUTES, DEFAULT_UNDERLYING);
}

function shift4_2330() {
  return dispatchCosmicShift("23:30_IST", DEFAULT_DURATION_MINUTES, DEFAULT_UNDERLYING);
}

/**
 * Backwards-compatible alias for manual evening dispatch.
 */
function triggerCosmicEveningRun() {
  return dispatchCosmicShift("18:00_IST", DEFAULT_DURATION_MINUTES, DEFAULT_UNDERLYING);
}

/**
 * Rapid 2-minute smoke test dispatch for end-to-end verification.
 */
function testSmokeDispatch() {
  return dispatchCosmicShift("smoke_test", "2", DEFAULT_UNDERLYING);
}

/**
 * Idempotent trigger setup/reset: clears all prior Cosmic shift triggers and installs
 * the exact 4 daily time-driven triggers at 05:30, 11:30, 17:00, and 23:30 IST.
 */
function setupFourDailyShifts() {
  const existing = ScriptApp.getProjectTriggers();
  let removed = 0;
  for (let i = 0; i < existing.length; i++) {
    const handler = existing[i].getHandlerFunction();
    if (MANAGED_HANDLERS.indexOf(handler) !== -1) {
      ScriptApp.deleteTrigger(existing[i]);
      removed++;
    }
  }
  Logger.log(`[RESET] Removed ${removed} prior Cosmic trigger(s).`);

  const created = [];
  for (let i = 0; i < SHIFT_SCHEDULES.length; i++) {
    const cfg = SHIFT_SCHEDULES[i];
    const trig = ScriptApp.newTrigger(cfg.handler)
      .timeBased()
      .everyDays(1)
      .atHour(cfg.hour)
      .nearMinute(cfg.minute)
      .inTimezone(TIMEZONE)
      .create();
    created.push({ handler: cfg.handler, shiftName: cfg.shiftName, id: trig.getUniqueId() });
    Logger.log(
      `[OK] Installed trigger ${cfg.handler} (${cfg.shiftName}) at ${cfg.hour}:${String(cfg.minute).padStart(2, "0")} ${TIMEZONE} | ID=${trig.getUniqueId()}`
    );
  }
  return created;
}

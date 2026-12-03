// The main host tarpits requests from some datacenter/Worker networks. The
// festival subdomains expose the same global users API and authentication,
// but are routed through a separate WAF policy.
const COSPLAY2 = "https://td12.cosplay2.ru";
const fetchCosplay2 = (url, options = {}) => fetch(url, {
  ...options,
  signal: AbortSignal.timeout(12000),
});

const browserHeaders = (cookie = "") => {
  const headers = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "ru-RU,ru;q=0.9,en;q=0.7",
    "Origin": COSPLAY2,
    "Referer": `${COSPLAY2}/`,
    "X-Requested-With": "XMLHttpRequest",
  };
  if (cookie) headers.Cookie = cookie;
  return headers;
};

const jsonResponse = (payload, status = 200) => new Response(JSON.stringify(payload), {
  status,
  headers: { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" },
});

const cookiePair = (response) => {
  const values = typeof response.headers.getSetCookie === "function"
    ? response.headers.getSetCookie()
    : [response.headers.get("set-cookie") || ""];
  return values.map((value) => value.split(";", 1)[0].trim()).filter(Boolean).join("; ");
};

const randomWid = () => {
  const bytes = new Uint8Array(16);
  crypto.getRandomValues(bytes);
  return [...bytes].map((value) => value.toString(16).padStart(2, "0")).join("");
};

const validUserId = (value) => {
  const parsed = Number.parseInt(String(value || ""), 10);
  return Number.isSafeInteger(parsed) && parsed > 0 && parsed <= 999999999999 ? parsed : 0;
};

const allowedCosplay2Redirect = (location, sourceUrl) => {
  if (!location) return "";
  const target = new URL(location, sourceUrl);
  const host = target.hostname.toLowerCase();
  if (target.protocol !== "https:" || !(host === "cosplay2.ru" || host.endsWith(".cosplay2.ru"))) {
    throw new Error("Cosplay2 returned an unsafe redirect");
  }
  return target.toString();
};

const seedAnonymousCookie = async () => {
  const sourceUrl = `${COSPLAY2}/`;
  const response = await fetchCosplay2(sourceUrl, {
    headers: browserHeaders(),
    redirect: "manual",
  });
  if (response.ok) return cookiePair(response);
  if (![301, 302, 303, 307, 308].includes(response.status)) {
    throw new Error(`Cosplay2 homepage returned HTTP ${response.status}`);
  }

  // A cold request to an event subdomain is redirected once through the main
  // host's anonymous autologin endpoint. Follow only that validated URL and
  // capture auth_ssid; do not automatically forward headers across origins.
  const autologinUrl = allowedCosplay2Redirect(response.headers.get("location"), sourceUrl);
  const autologin = await fetchCosplay2(autologinUrl, {
    headers: browserHeaders(),
    redirect: "manual",
  });
  if (![200, 301, 302, 303, 307, 308].includes(autologin.status)) {
    throw new Error(`Cosplay2 autologin returned HTTP ${autologin.status}`);
  }
  const cookie = cookiePair(autologin) || cookiePair(response);
  if (!cookie) throw new Error("Cosplay2 autologin did not return an anonymous cookie");
  return cookie;
};

const fetchEvents = async (userId, cookie) => {
  const response = await fetchCosplay2(`${COSPLAY2}/api/users/get_events`, {
    method: "POST",
    headers: { ...browserHeaders(cookie), "Content-Type": "application/json" },
    body: JSON.stringify({ userId, wid: randomWid() }),
    redirect: "manual",
  });
  if (!response.ok) throw new Error(`Cosplay2 events returned HTTP ${response.status}`);
  return response.json();
};

const publicProfile = async (userId) => {
  const cookie = await seedAnonymousCookie();
  const response = await fetchCosplay2(`${COSPLAY2}/users/${userId}`, {
    headers: browserHeaders(cookie),
    redirect: "manual",
  });
  if (!response.ok) throw new Error(`Cosplay2 profile returned HTTP ${response.status}`);
  const html = await response.text();
  const marker = `"@id": "https://cosplay2.ru/users/${userId}"`;
  const markerIndex = html.indexOf(marker);
  const profileBlock = markerIndex >= 0 ? html.slice(markerIndex, markerIndex + 700) : "";
  const match = profileBlock.match(/"name"\s*:\s*"([^"]+)"/i);
  if (!match) throw new Error("Cosplay2 profile name was not found in HTML");
  return match[1].replace(/\\u([0-9a-f]{4})/gi, (_all, code) => String.fromCharCode(Number.parseInt(code, 16)));
};

const privateApplications = async (username, password) => {
  if (!username || !password || username.length > 255 || password.length > 512) {
    throw new Error("Cosplay2 credentials are missing");
  }
  const checkResponse = await fetchCosplay2(`${COSPLAY2}/api/users/logincheck`, {
    method: "POST",
    headers: { ...browserHeaders(), "Content-Type": "application/json" },
    body: JSON.stringify({ name: username, password }),
    redirect: "manual",
  });
  if (!checkResponse.ok) throw new Error(`Cosplay2 login check returned HTTP ${checkResponse.status}`);
  const checkPayload = await checkResponse.json();
  const user = checkPayload && typeof checkPayload.user === "object" ? checkPayload.user : null;
  const userId = validUserId(user && user.id);
  if (!userId || (checkPayload.message && checkPayload.message !== "ok")) {
    throw new Error("Cosplay2 rejected credentials");
  }

  const form = new URLSearchParams({
    name: username,
    password,
    rememberme: "1",
    returnto: COSPLAY2,
  });
  const loginResponse = await fetchCosplay2(`${COSPLAY2}/api/users/login`, {
    method: "POST",
    headers: { ...browserHeaders(), "Content-Type": "application/x-www-form-urlencoded" },
    body: form,
    redirect: "manual",
  });
  if (loginResponse.status < 200 || loginResponse.status >= 400) {
    throw new Error(`Cosplay2 login returned HTTP ${loginResponse.status}`);
  }
  const cookie = cookiePair(loginResponse) || cookiePair(checkResponse);
  if (!cookie) throw new Error("Cosplay2 login did not return a session cookie");
  const payload = await fetchEvents(userId, cookie);
  return { user: { id: userId, title: String(user.title || user.name || "") }, payload };
};

const festivalCatalog = async () => {
  const cookie = await seedAnonymousCookie();
  const response = await fetchCosplay2(`${COSPLAY2}/`, {
    headers: { ...browserHeaders(cookie), "Accept": "text/html,application/xhtml+xml" },
    redirect: "manual",
  });
  if (!response.ok) throw new Error(`Cosplay2 festival catalog returned HTTP ${response.status}`);
  const html = await response.text();
  if (!html.includes("application/ld+json")) throw new Error("Cosplay2 festival catalog has no structured events");
  return html;
};

const validEventUrl = (value) => {
  const target = new URL(String(value || ""));
  const host = target.hostname.toLowerCase();
  if (target.protocol !== "https:" || !(host === "cosplay2.ru" || host.endsWith(".cosplay2.ru"))) {
    throw new Error("Invalid Cosplay2 event URL");
  }
  return `${target.protocol}//${target.host}`;
};

const eventRequestState = async (eventUrl) => {
  const origin = validEventUrl(eventUrl);
  const response = await fetchCosplay2(`${origin}/api/events/get_newrequest_state`, {
    headers: { ...browserHeaders(), "Origin": origin, "Referer": `${origin}/create_request` },
    redirect: "manual",
  });
  if (!response.ok) throw new Error(`Cosplay2 nominations returned HTTP ${response.status}`);
  return response.json();
};

export default {
  async fetch(request, env) {
    if (request.method !== "POST") return jsonResponse({ ok: false, error: "POST required" }, 405);
    const expected = String(env.GATEWAY_TOKEN || "");
    const supplied = request.headers.get("Authorization") || "";
    if (!expected || supplied !== `Bearer ${expected}`) {
      return jsonResponse({ ok: false, error: "Unauthorized" }, 401);
    }

    try {
      const body = await request.json();
      const path = new URL(request.url).pathname;
      if (path === "/v1/public-profile") {
        const userId = validUserId(body.user_id);
        if (!userId) return jsonResponse({ ok: false, error: "Invalid user_id" }, 400);
        return jsonResponse({ ok: true, user_id: userId, title: await publicProfile(userId) });
      }
      if (path === "/v1/public-applications") {
        const userId = validUserId(body.user_id);
        if (!userId) return jsonResponse({ ok: false, error: "Invalid user_id" }, 400);
        const cookie = await seedAnonymousCookie();
        return jsonResponse({ ok: true, payload: await fetchEvents(userId, cookie) });
      }
      if (path === "/v1/private-applications") {
        const result = await privateApplications(String(body.username || ""), String(body.password || ""));
        return jsonResponse({ ok: true, ...result });
      }
      if (path === "/v1/festival-catalog") {
        return jsonResponse({ ok: true, html: await festivalCatalog() });
      }
      if (path === "/v1/event-request-state") {
        return jsonResponse({ ok: true, payload: await eventRequestState(body.event_url) });
      }
      return jsonResponse({ ok: false, error: "Not found" }, 404);
    } catch (error) {
      return jsonResponse({ ok: false, error: String(error && error.message || "Gateway error") }, 502);
    }
  },
};

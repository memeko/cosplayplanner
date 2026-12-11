(function () {
  "use strict";
  const storageKey = "cosplay-planner-cookie-consent-v1";
  const counterId = 108331088;
  let banner;

  function readChoice() {
    try { return window.localStorage.getItem(storageKey); } catch (_) { return null; }
  }

  function loadMetrika() {
    if (window.__cosplayMetrikaLoaded) return;
    window.__cosplayMetrikaLoaded = true;
    window.ym = window.ym || function () { (window.ym.a = window.ym.a || []).push(arguments); };
    window.ym.l = Date.now();
    const script = document.createElement("script");
    script.async = true;
    script.src = "https://mc.yandex.ru/metrika/tag.js?id=" + counterId;
    document.head.appendChild(script);
    window.ym(counterId, "init", {
      ssr: true, webvisor: true, clickmap: true, ecommerce: "dataLayer",
      referrer: document.referrer, url: location.href,
      accurateTrackBounce: true, trackLinks: true
    });
  }

  function saveChoice(choice) {
    try { window.localStorage.setItem(storageKey, choice); } catch (_) { /* no persistent storage */ }
    if (choice === "accepted") loadMetrika();
    if (choice === "rejected" && window.__cosplayMetrikaLoaded && typeof window.ym === "function") {
      window.ym(counterId, "destruct");
      window.__cosplayMetrikaLoaded = false;
    }
    if (banner) banner.hidden = true;
  }

  function showBanner() {
    if (!banner) return;
    banner.hidden = false;
    banner.querySelector("[data-cookie-accept]")?.focus();
  }

  document.addEventListener("DOMContentLoaded", function () {
    banner = document.getElementById("cookie-banner");
    const choice = readChoice();
    if (choice === "accepted") loadMetrika();
    if (choice !== "accepted" && choice !== "rejected") showBanner();
    document.querySelectorAll("[data-cookie-settings]").forEach(function (button) {
      button.addEventListener("click", showBanner);
    });
    banner?.querySelector("[data-cookie-accept]")?.addEventListener("click", function () { saveChoice("accepted"); });
    banner?.querySelector("[data-cookie-reject]")?.addEventListener("click", function () { saveChoice("rejected"); });
  });
})();

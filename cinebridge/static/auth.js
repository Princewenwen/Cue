(() => {
  "use strict";

  const form = document.getElementById("cue-unlock-form");
  const input = document.getElementById("cue-password");
  const btn = document.getElementById("cue-unlock-btn");
  const errEl = document.getElementById("cue-auth-error");

  if (!form || !input || !btn) return;

  function showError(msg) {
    if (!errEl) return;
    errEl.textContent = msg || "访问密码不正确";
    errEl.hidden = false;
  }

  input.addEventListener("input", () => {
    if (errEl && !errEl.hidden) errEl.hidden = true;
  });

  form.addEventListener("submit", async (e) => {
    e.preventDefault();
    const password = (input.value || "").trim();
    if (!password) {
      showError("请输入个人访问密码");
      input.focus();
      return;
    }
    btn.disabled = true;
    const origText = btn.textContent;
    btn.textContent = "验证中…";
    try {
      const basePrefix = String(window.location.pathname || "")
        .replace(/\/index\.html$/, "")
        .replace(/\/+$/, "");
      const loginUrl = basePrefix ? `${basePrefix}/api/auth/login` : "/api/auth/login";
      const res = await fetch(loginUrl, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Accept: "application/json",
        },
        body: JSON.stringify({ password }),
      });
      let payload = null;
      try {
        payload = await res.json();
      } catch {
        payload = null;
      }
      if (res.ok && payload && payload.ok) {
        window.location.replace(basePrefix ? `${basePrefix}/` : "/");
        return;
      }
      showError((payload && payload.detail) || "访问密码不正确");
      input.select();
    } catch {
      showError("网络连接异常，请稍后重试");
    } finally {
      btn.disabled = false;
      btn.textContent = origText;
    }
  });
})();

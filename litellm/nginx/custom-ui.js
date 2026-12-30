// Marks the page for custom-ui.css: whether the signed-in user is an admin
// (admins keep the full interface), and which page is open.
(function () {
  var lastToken = null;

  function readToken() {
    var row = document.cookie.split("; ").find(function (c) {
      return c.indexOf("token=") === 0;
    });
    return row ? decodeURIComponent(row.slice(6)) : "";
  }

  function claims(token) {
    try {
      var part = token.split(".")[1].replace(/-/g, "+").replace(/_/g, "/");
      return JSON.parse(atob(part));
    } catch (e) {
      return {};
    }
  }

  function check() {
    var token = readToken();
    if (token === lastToken) return;
    lastToken = token;
    document.documentElement.removeAttribute("data-litellm-admin");
    var session = claims(token);
    if (!session.key) return;

    var headers = {};
    headers[session.auth_header_name || "Authorization"] = "Bearer " + session.key;
    fetch("/management/v1/users/me", { headers: headers })
      .then(function (r) { return r.ok ? r.json() : {}; })
      .then(function (user) {
        if (token === lastToken && user.user_role === "proxy_admin") {
          document.documentElement.setAttribute("data-litellm-admin", "");
        }
      })
      .catch(function () {});
  }

  function markPage() {
    var match = location.pathname.match(/\/ui\/([^/]+)/);
    document.documentElement.setAttribute("data-litellm-page", match ? match[1] : "");
  }

  ["pushState", "replaceState"].forEach(function (name) {
    var original = history[name];
    history[name] = function () {
      var result = original.apply(this, arguments);
      markPage();
      return result;
    };
  });
  window.addEventListener("popstate", markPage);

  markPage();
  check();
  setInterval(check, 1000); // picks up sign-in and sign-out
})();

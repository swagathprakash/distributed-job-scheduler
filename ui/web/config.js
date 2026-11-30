/* ---------------------------------------------------------------------------
 * Scheduler UI - deploy-time backend configuration.
 *
 * Plain JavaScript, no build step. Leave values empty for the scheduler's
 * embedded /ui/ server (same-origin defaults are used automatically).
 *
 * For the GitHub Pages site, configure the backend from the UI instead of
 * editing this file:
 *   - "Backend connection" form on the Health & Config tab (per browser), or
 *   - ?apiBase=...&statusUrl=... query parameters (one-off link)
 *
 * EC2 values used by this project:
 *   apiBaseUrl: http://13.211.128.121:8081/ui/api
 *   statusUrl:  http://13.211.128.121:8081/status
 *
 * Note: browsers block HTTP API calls from the HTTPS GitHub Pages site.
 * Use an HTTPS URL in front of EC2 if you see a mixed-content error.
 *
 * NEVER put credentials or secrets in this file: it is public.
 * ------------------------------------------------------------------------ */
window.SCHEDULER_UI_CONFIG = {
  apiBaseUrl: '',
  statusUrl: '',

  /* Set true only if the backend proxy uses cookie/basic-auth sessions.
     Then set UI_CORS_ALLOW_CREDENTIALS=true and an explicit (non-*)
     UI_CORS_ALLOWED_ORIGINS on the backend. */
  withCredentials: false
};

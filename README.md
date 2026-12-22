# MPD Proxy: GitHub + Render Free + Upstash Free

This project packages the uploaded Node.js server for a **private testing deployment**.
Only relay streams and use API credentials where you are authorized to do so. This proxy does not grant subscriptions or DRM licenses.

## What changed from your uploaded server
- All existing manifest/segment/admin/channels routes are mounted under `/p/<PROXY_ACCESS_KEY>/` so they cannot be called anonymously without the unpredictable prefix. The original route handlers remain intact, with mount-aware URL rewriting.
- Added public `GET /healthz` for Render health checks and a non-sensitive `GET /` status response.
- Added HTTPS CDN allowlist validation for redirected and segment URLs.
- Added a Render Blueprint, gitignore, safe placeholder env file, and Node version.
- Note: the access key is present in playback URLs and may appear in browser history, app logs, or CDN logs. Treat these URLs as secrets and do not post them publicly. For a broadly distributed app, use proper per-user authorization and expiring signed URLs instead.

## 1. GitHub (source)
1. Create a new GitHub repository, e.g. `mpd-proxy` (private recommended).
2. Extract this ZIP on your PC.
3. In the GitHub repository, choose **Add file > Upload files** and upload all extracted files, including `server.js`, `package.json`, `render.yaml`, `.node-version`, `.gitignore` and `README.md`. GitHub web interface may hide dotfiles in the file-picker depending on the operating system; check them after committing.
4. Click **Commit changes**. Never upload `.env`, tokens, or passwords.

## 2. Upstash (persistent Redis storage)
1. Create an Upstash account at https://console.upstash.com/.
2. In Redis, create one free database near Render's Singapore region if offered.
3. Find `UPSTASH_REDIS_REST_URL` and `UPSTASH_REDIS_REST_TOKEN` in the database details. Keep both private.
4. Upstash here stores refresh and access tokens; the video bytes do not go into Redis.

## 3. Render (free Node.js web service)
Option A: Select **New > Blueprint**, connect this GitHub repo, approve the Free service in `render.yaml`, and enter secret environment variables on creation.
Option B: Select **New > Web Service**, link the GitHub repo, runtime **Node**, plan **Free**, region **Singapore**, build command `npm install`, start command `npm start`, health path `/healthz`, and set the environment variables below. For option B manually generate strong values for `PROXY_ACCESS_KEY` and `ADMIN_KEY`.

Required environment variables:
- `PROXY_ACCESS_KEY`: Render Blueprint auto-generates one; keep secret.
- `UPSTASH_REDIS_REST_URL`: Your Upstash REST URL.
- `UPSTASH_REDIS_REST_TOKEN`: Your Upstash REST token.
- `ADMIN_KEY`: Render Blueprint auto-generates one; keep secret.
- `DEVICE_ID`: An actual device ID from the legitimate provider client, if applicable to your authorized integration.
- `REFRESH_TOKEN`: An existing authorized refresh token, only if authorized access to the provider requires it.
- `COUNTRY_CODE`: `SG` in the Blueprint. Adjust to your genuinely authorized region, not to evade geographic restrictions.
Optional: `AUTH_TOKEN`, `IW_USERAGENT`.
No need to manually set `PORT`; Render supplies it. The app binds to `0.0.0.0`.

## 4. Verify
After a successful deployment, replace `YOUR-APP` with your Render name.
- Public health: `https://YOUR-APP.onrender.com/healthz` -> `{"status":"ok"}`.
- Root status: `https://YOUR-APP.onrender.com/` -> `{"status":"ok",...}`.
- Authorized channel catalog: `https://YOUR-APP.onrender.com/p/YOUR_PROXY_ACCESS_KEY/channels` -> JSON of your channel names and URLs.
- Without the correct key: `https://YOUR-APP.onrender.com/p/WRONG/channels` -> 403.
Only test MPD routes with media you are entitled to receive and relay.

## 5. Know the free-tier limitations
Render Free services sleep after roughly 15 minutes without inbound traffic; waking can take about a minute. Idle sleep stops the timer-driven token-refresh loop. The next eligible request may refresh expired tokens, but expired or revoked provider credentials need to be renewed legitimately. Upstash persists across server restarts. Streaming video can exhaust Render outbound bandwidth quickly; Free is not suitable for continuous live streaming.

## Troubleshooting
- `404` on `/channels`: You forgot the `/p/<PROXY_ACCESS_KEY>` prefix.
- `403` on `/p/<key>/channels`: The key does not match `PROXY_ACCESS_KEY` exactly.
- `502` for manifest: inspect Render logs for an upstream entitlement, DNS, permission, or fetch error. Do not put secrets in logs.
- Redis isn't loading: check REST URL + token and ensure you created an Upstash Redis database.
- Cold start: open `/healthz` to verify service readiness.

## Security cautions
This private testing configuration uses a shared secret embedded in URL paths for compatibility with DASH players. Do not use it as per-user access control for a public app; users can share the URLs. Authenticate and authorize each user at the application layer if you deploy for others, and check streaming-provider terms. The code has not been tested against live content/provider APIs; provider policies, subscription, DRM and playback restrictions still apply.

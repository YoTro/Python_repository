# Troubleshooting Guide

This guide provides solutions to common issues you might encounter while developing or running the AWS V2 Hybrid Intelligence Platform. It covers problems related to data acquisition, LLM interactions, environment setup, and architecture.

## 1. Data Acquisition (Scraping) Issues

*   **`🚨 LOGIN REQUIRED: Amazon is requesting login...` (in logs)**:
    *   **Cause**: Amazon has detected an unauthenticated session, especially for deeper pages like reviews.
    *   **Solution**: Use the `refresh_amazon_cookies` MCP tool with `headless=false` and `wait_for_login=true`. A browser window will open, allowing you to log in manually. After successful login, the cookies will be saved and reused.

*   **`403 Forbidden`, `503 Service Unavailable`, or Empty Results for Search/Details**:
    *   **Cause**: Amazon's anti-bot system has likely blocked your IP or detected bot-like behavior.
    *   **Solution 1**: Wait for some time (e.g., 30-60 minutes). Your IP might be temporarily blacklisted.
    *   **Solution 2**: Use a VPN or proxy. Configure proxies in `config/settings.json` and enable `use_proxy` in your `AmazonBaseScraper` instance or CLI arguments.
    *   **Solution 3**: Force a cookie refresh (`refresh_amazon_cookies` MCP tool) to get a new session.

*   **Reviews AJAX endpoint always returns `403` even with valid cookies**:
    *   **Cause**: Amazon WAF binds the `aws-waf-token` cookie to the **TLS JA3 fingerprint** of the browser that solved the WAF JS challenge. When curl_cffi's `impersonate` target (e.g., `chrome136`) differs from the real Chrome binary that captured the token, the WAF detects the fingerprint mismatch and rejects the AJAX request. Changing the `User-Agent` header alone does not fix this — JA3 is derived from the TLS handshake, not HTTP headers.
    *   **Diagnosis**: Check if the AJAX `403` body is Amazon's "Page Not Found" HTML (not a WAF block page). If so, the WAF accepted the connection but the CSRF token (`anti-csrftoken-a2z`) is absent — see the entry below.
    *   **Solution**: Install a Chrome version that matches a curl_cffi built-in impersonation target. As of curl_cffi 0.15.x the highest available target is **`chrome146`**. Install Chrome 146 so that DrissionPage (the browser fallback tier) and curl_cffi both present identical Chrome 146 JA3/Akamai fingerprints:
        ```bash
        # Upgrade curl_cffi first (0.15.x adds chrome142/chrome145/chrome146 targets)
        pip install 'curl_cffi>=0.15.0'
        # Then install Chrome 146 and update config/cookies.json UA:
        # "user_agent": "Mozilla/5.0 ... Chrome/146.0.0.0 Safari/537.36"
        ```
        If your installed Chrome is newer than any curl_cffi built-in target, use the custom `ja3=` / `akamai=` parameters (available in curl_cffi ≥ 0.15.1) with the fingerprint captured from `https://tls.browserleaks.com/json` via DrissionPage, and pass it to `AsyncSession(ja3=..., akamai=...)` in `src/core/scraper.py`.

*   **`aws-waf-token` not issued / still `MISSING` after login and reviews page warmup**:
    *   **Cause**: The WAF suppresses token issuance when the User-Agent version does not match the TLS JA3 fingerprint. For example, sending a `Chrome/122` UA through a Chrome 146 TLS handshake is a detectable inconsistency — Amazon's WAF treats the session as suspicious and withholds the token.
    *   **How the system auto-resolves this**: `AMAZON_UA` in `src/core/utils/cookie_helper.py` is no longer a hardcoded string — it is computed at startup by detecting the installed Chrome binary version and mapping it to the nearest curl_cffi target in `_CFFI_TARGETS`. Both the HTTP `User-Agent` header and the curl_cffi `impersonate` target are derived from the same resolved version, so they always agree. No manual update is needed when Chrome is upgraded.

*   **AJAX tier returns `403` for Chrome versions between curl_cffi targets (e.g. Chrome 126)**:
    *   **Cause**: curl_cffi has built-in impersonation targets only for specific Chrome versions: `119, 120, 124, 131, 136, 142, 146`. If the installed Chrome is version 126 (between `124` and `131`), DrissionPage presents the real Chrome 126 JA3 fingerprint to Amazon's WAF, and the `aws-waf-token` is bound to that JA3. curl_cffi has no `chrome126` target — it falls back to `chrome124` — so its JA3 differs from the token's JA3 and every AJAX request gets `403`. This is a fundamental limitation, not a configuration mistake.
    *   **Solution**: Install Chrome at one of the supported target versions. The highest available target is always preferred: **Chrome 146** as of curl_cffi 0.15.x. When the mismatch is detected at startup, the log will show:
        ```
        ⚠️  Chrome 126 installed but nearest curl_cffi target is chrome124.
            AJAX tier may get 403. Install Chrome 146 to eliminate the mismatch.
        ```
    *   **Advanced**: If upgrading Chrome is not an option, use curl_cffi's `ja3=` parameter (available ≥ 0.15.1) with the actual JA3 captured from `https://tls.browserleaks.com/json` via DrissionPage after login, and pass it to `AsyncSession(ja3=..., akamai=...)` in `src/core/scraper.py`.

*   **Reviews AJAX `403` after fixing JA3 — `anti-csrftoken-a2z` missing**:
    *   **Cause**: The `anti-csrftoken-a2z` header required by Amazon's AJAX endpoint is **not a browser cookie** — it is generated client-side by Amazon's JavaScript (`P.register`) and is not present in the static HTML that curl_cffi fetches. It cannot be extracted from HTML alone and is not captured by CDP `Network.getAllCookies`.
    *   **Solution**: The browser fallback tier (Tier 3 in `CommentsExtractor`) captures this token automatically on the first "Show 10 more" button click via DrissionPage's network listener and persists it to `config/cookies.json`. **On a cold start (fresh install, cookie expiry, or Chrome reinstall), trigger the browser tier once** by calling `get_all_comments` with `max_pages ≥ 2` when both AJAX and HTML are blocked — the system bootstraps automatically. After the first successful browser run, the token is on disk and all subsequent cold-start AJAX calls will include it.
    *   **Manual trigger**: Refresh cookies via either entry point — both call `AmazonCookieHelper.fetch_fresh_cookies(wait_for_manual=True)`, open a browser window, wait for login, and save all cookies (including `aws-waf-token`) to `config/cookies.json`:
        - **CLI**: `PYTHONPATH=. venv311/bin/python main.py --refresh-cookies`
        - **Feishu bot**: send `更新亚马逊 Cookies`

*   **`0 reviews` returned after reinstalling or upgrading Chrome**:
    *   **Cause**: The saved `aws-waf-token` in `config/cookies.json` was issued for the old Chrome binary's JA3 fingerprint. After a Chrome version change the token is no longer valid for either the browser (new JA3) or curl_cffi. Additionally, Amazon session cookies may have expired or been invalidated.
    *   **Solution**: Refresh cookies via either entry point:
        - **CLI**: `PYTHONPATH=. venv311/bin/python main.py --refresh-cookies`
        - **Feishu bot**: send `更新亚马逊 Cookies`

        Log in when the browser window opens. `AmazonCookieHelper` saves fresh cookies tied to the newly installed Chrome's JA3. Also update the `AMAZON_UA` constant in `src/core/utils/cookie_helper.py` to match the new Chrome version — this keeps the UA, JA3, and curl_cffi impersonation target consistent across all code paths.

*   **`TypeError: 'Product' object is not callable` in Agent code**:
    *   **Cause**: This usually happens when you try to `await asyncio.to_thread(product_object)` instead of `await asyncio.to_thread(extractor.enrich_product, product_object)`.
    *   **Solution**: Ensure you are passing the function reference and its arguments to `asyncio.to_thread`, not the result of a function call.

## 2. LLM Interaction Issues

*   **`404 models/gemini-... is not found...` or `Model Not Found`**:
    *   **Cause**: The LLM provider (e.g., Gemini) cannot find the specified model name, often due to regional availability or incorrect naming conventions for the API version.
    *   **Solution**: The `GeminiProvider` now attempts to auto-discover and rotate through common model names (`gemini-1.5-pro-latest` → `gemini-1.5-flash-latest` → `gemini-1.0-pro` fallback). If this still fails, double-check your API Key and consult the Google AI Studio documentation for available model names.

*   **`AttributeError: module 'google.genai' has no attribute 'configure'` or `'Model' object has no attribute 'supported_generation_methods'`**:
    *   **Cause**: This indicates an `google-generativeai` SDK version mismatch. The codebase uses the `google-genai` SDK (`from google import genai`). Newer API calls were used with an older SDK version.
    *   **Solution**: Upgrade your Google Generative AI SDK: `pip install google-generativeai --upgrade`. Alternatively, ensure `GeminiProvider` uses API calls compatible with your installed SDK version.

*   **LLM Output is Malformed JSON / Raw JSON returned to user**:
    *   **Cause**: The LLM did not escape special characters (newlines, quotes) inside long string parameters (common with `export_md`).
    *   **Solution**: The system now uses `OutputParser.parse_dirty_json` to auto-repair these errors. If failure persists, ensure the system prompt includes the `CRITICAL: JSON ESCAPING` constraint.

*   **High Latency for Chinese Prompts (Local Model loading unnecessarily)**:
    *   **Cause**: Heuristic pre-screening in the `IntelligenceRouter` was missing Chinese keywords, triggering local model classification.
    *   **Solution**: Heuristics now include keywords like "分析", "提取", "清洗". Check `src/intelligence/router/__init__.py` if custom intents are not routing correctly.

*   **Claude API errors (`403`, `429`, model not available)**:
    *   **Cause**: Invalid API key, rate limiting, or model access not enabled for your Anthropic account.
    *   **Solution**: Verify `ANTHROPIC_API_KEY` in `.env`. The `ClaudeProvider` uses model priority fallback (`claude-3-opus-20240229` → `claude-3-sonnet-20240229` → `claude-3-haiku-20240307`). Check your account's model access at console.anthropic.com.

*   **DeepSeek `AuthenticationError` / `401 Unauthorized`**:
    *   **Cause**: Missing or invalid API key.
    *   **Solution**: Set `DEEPSEEK_API_KEY` in `.env`. Verify the key at [platform.deepseek.com](https://platform.deepseek.com).

*   **DeepSeek `404 model not found`**:
    *   **Cause**: Passing a retired or unsupported model name directly to the API instead of going through `DeepSeekProvider`.
    *   **Solution**: Use `DEEPSEEK_MODEL=deepseek-flash` in `.env`. `deepseek-v4-flash` and `deepseek-v4-flash-vision-exp` remain accepted provider aliases and are routed to `deepseek-flash`; `deepseek-v4-pro` is routed there after its 2026-09-14T04:00Z retirement cutoff.

*   **DeepSeek cost shows `0.0` despite successful calls**:
    *   **Cause**: `PriceManager` cannot find the pricing config, or the model name passed to `calculate_cost` did not resolve to a canonical ID.
    *   **Solution**: Check that `src/intelligence/providers/config/deepseek_pricing.json` exists. Enable DEBUG logging for `src.intelligence.providers.price_manager` and verify `normalize_model_name()` returns `deepseek-flash` or `deepseek-v4-pro`.

*   **`ImportError: No module named 'openai'` when using DeepSeekProvider**:
    *   **Cause**: `DeepSeekProvider` uses the `openai` Python package for the OpenAI-compatible endpoint.
    *   **Solution**: Add `openai` to the `dependencies` list in `pyproject.toml`, then re-run `pip install -e .`.

*   **Local LLM (`llama.cpp`) Silent or Slow Response**:
    *   **Cause**: The local model might be taking too long to respond, is stuck, or not running efficiently.
    *   **Solution**: `LlamaCppProvider` now has a 120-second timeout. If it times out, you'll receive a specific fallback message. Check:
        *   `LOCAL_MODEL_PATH` in `.env` points to the *absolute* path of your `.gguf` model file.
        *   `llama-cpp-python` installation and GPU support (`n_gpu_layers=-1` for Metal/CUDA).
        *   Use `tests/unit/test_local_llm_direct.py` for isolated troubleshooting of the local model.

## 3. Agent Behavior Issues

*   **Agent asks user for Bitable ID / table_id instead of creating one**:
    *   **Cause**: The system prompt's Autonomous Output Rules were missing or the agent's LLM didn't follow them.
    *   **Solution**: The `mcp_agent_system.md` template now includes explicit rules: if the user requests Bitable output without providing `app_token`, the agent must call `create_feishu_bitable` autonomously. If this still occurs, check that `PromptBuilder` is being used (not an inline system prompt).

*   **Agent stops at step N with "Agent reached maximum iterations"**:
    *   **Cause**: In the old architecture, `max_steps` was a hard limit. This has been replaced with cloud token budgeting.
    *   **Solution**: `max_steps` is now for progress display only. The real limit is `token_budget` (default 50,000 cloud tokens). When exceeded, the agent forces a final summary instead of failing. If you see this error, you may be running an outdated `mcp_agent.py`.

*   **Agent confuses `xiyou_keyword_analysis` with `search_products`**:
    *   **Cause**: With 48 tools listed flat, the LLM could not distinguish similar tools.
    *   **Solution**: Tools are now grouped by category (DATA/COMPUTE/FILTER/OUTPUT) in the system prompt. Tool descriptions include explicit disambiguation: "[Third-party Xiyouzhaoci tool, NOT Amazon search]".

*   **Agent calls the same tool with identical arguments in a loop**:
    *   **Cause**: LLM reasoning failure, often caused by weak model routing (e.g., local model handling `DEEP_REASONING` tasks).
    *   **Solution**: Three safeguards are in place: (1) `DEEP_REASONING` is forced for all agent calls, (2) duplicate detection after 2 identical calls injects a correction hint, (3) `ToolRegistry._validate_arguments()` strips hallucinated parameters.

*   **`Output domain could not route tool: ...` Error**:
    *   **Cause**: The centralized `handle_output_tool` aggregator lacks a keyword match for the specific tool name.
    *   **Solution**: Update the routing logic in `src/mcp/servers/output/tools/__init__.py` to include the new tool's naming pattern.

*   **`send_feishu_local_file` parameter confusion**:
    *   **Cause**: Distinguishing between `file_path` (source on disk) and `filename` (display name in Feishu).
    *   **Solution**: Ensure `export_md` is called first to generate the local file. The agent should use the absolute path returned by the tool for `file_path`.

*   **`Xiyouzhaoci auth token not found` or `Xiyou Auth required` — agent gets stuck**:
    *   **Cause**: The Xiyouzhaoci token is expired or missing. In the new architecture, this triggers a `JobSuspendedError` and expects human interaction via a QR code.
    *   **Solution**: Ensure you are using an interactive client (like Feishu) that can render the `INTERACTION_REQUIRED` signal as a card. If using CLI, follow the Markdown link printed in the terminal, scan the QR code within 120 seconds, and manually trigger the resume command (or reply 'I have scanned' if the CLI agent supports it). Check `data/sessions/` to ensure the session status is `suspended_for_human`.

*   **Feishu Bot throws `processor not found, type: card.action.trigger`**:
    *   **Cause**: You clicked the "I have scanned" button on the Feishu card, but the bot listener isn't configured to handle interactive card actions.
    *   **Solution**: Ensure `src/entry/feishu/bot_listener.py` has `register_p2_card_action_trigger` enabled and the `InteractionRegistry` is properly imported. Restart the bot listener process.

*   **Agent task hangs indefinitely after scanning QR code**:
    *   **Cause**: The webhook from the Feishu card click didn't reach your server, or the `JobManager` failed to resume the job.
    *   **Solution**:
        1. Check the bot listener logs for `Received card action trigger: VERIFY_XIYOU_LOGIN`.
        2. Ensure the `JobManager` Reaper task hasn't already cancelled the job (timeout is 120-300 seconds).
        3. Verify that `job_mgr.resume(job_id)` is returning `True`.

## 4. Environment & Import Issues

*   **`ImportError: attempted relative import with no known parent package`**:
    *   **Cause**: You're running a submodule directly (e.g., `python src/mcp/server.py`) instead of as part of the package or via an absolute path setup.
    *   **Solution**: This was addressed by modifying `src/mcp/server.py` to use absolute imports and adding `sys.path.insert(0, project_root)`. Ensure you are running with `venv311/bin/python src/mcp/server.py` or similar.

*   **`No module named '...'` after `pip install`**:
    *   **Cause**: The library might not be installed in the currently active virtual environment, or it is missing from `pyproject.toml`.
    *   **Solution**: Add the package to `dependencies` in `pyproject.toml`, then re-run `pip install -e .` inside your `venv311` after activating it.

*   **`src/core/fallback.py` causes circular import or wrong dependency**:
    *   **Cause**: The `FallbackHandler` was incorrectly placed in the `src/core/` layer, violating dependency rules.
    *   **Solution**: `fallback.py` has been moved to `src/intelligence/fallback.py`, which is its correct domain. Ensure all import paths are updated accordingly.

## 5. Rate Limiting Issues

*   **Feishu command rejected with `"Rate limit exceeded for Feishu workflow"`**:
    *   **Cause**: Either the per-chat cooldown window (default 5 s) has not expired, or the daily tenant quota (`free`: 50 req/day) is exhausted.
    *   **Solution (cooldown)**: Wait for the cooldown window to pass. Adjust `entry_limits.feishu_workflow.cooldown_seconds` in `config/rate_limits.yaml` if the default is too aggressive.
    *   **Solution (quota)**: Check `RateLimiter()._tenant_counters` for today's count. Upgrade `plan_tier` in `AuthMiddleware` or increase `tenant_quotas.free.daily_requests`.

*   **Job fails immediately with `"Per-chat concurrent limit reached"`**:
    *   **Cause**: The same Feishu chat already has `per_chat_concurrent` jobs in `PENDING` or `RUNNING` state (default: 2 for `feishu_workflow`, 1 for `feishu_explore`).
    *   **Solution**: Wait for the previous job to complete. To raise the limit, increase `entry_limits.feishu_workflow.per_chat_concurrent` in `config/rate_limits.yaml`.
    *   **Debugging**: Check `RateLimiter()._concurrent` for the current slot counts (key format: `"feishu_workflow:chat_<id>"`).

*   **Job fails with `"Global concurrent limit reached"`**:
    *   **Cause**: The total number of active jobs of this entry type across all chats has reached `concurrent_jobs` (default: 10 for `feishu_workflow`, 3 for `feishu_explore`).
    *   **Solution**: Increase `entry_limits.<type>.concurrent_jobs` or add more `max_workers` to `JobManager`.

*   **Concurrent slot counter appears stuck (counter never decrements)**:
    *   **Cause**: Should not happen — `concurrent_slot()` uses `try/finally` to guarantee release even on crash or `asyncio.CancelledError`. If observed, a job is likely still running (status `RUNNING`) rather than truly leaked.
    *   **Debugging**: Inspect `get_job_manager()._jobs` for any records stuck in `RUNNING` status. Check worker logs for exceptions that were silently swallowed upstream.

*   **External API client gets `RetryableError: xiyouzhaoci source rate limit timeout`**:
    *   **Cause**: The token bucket for `xiyouzhaoci` has been exhausted and no token refilled within the 30-second timeout (default). This happens when many parallel tasks hit the same source.
    *   **Solution**: Reduce `parallel_concurrency` in `config/workflow_defaults.yaml`, or increase `source_limits.xiyouzhaoci.requests_per_minute` / `burst` in `config/rate_limits.yaml`.

*   **External API returns `429 Too Many Requests` repeatedly**:
    *   **Cause**: The token-bucket rate in `source_limits` is higher than the actual API limit, or a burst of requests depleted the API provider's quota.
    *   **Solution**: The client automatically retries up to 3 times with exponential backoff (reads `Retry-After` header when present). If retries are exhausted, `RetryableError` is raised and the job is marked `FAILED`. Reduce `requests_per_minute` in `config/rate_limits.yaml` for the offending source.

## 6. Workflow Resume & Checkpoint Issues

*   **Job fails mid-workflow — how to resume from the last checkpoint**:
    *   **Cause**: Any unhandled exception in a `ProcessStep` or `EnrichStep` saves the current checkpoint and marks the job `FAILED`. The checkpoint file is kept at `data/checkpoints/<job_id>.json`.
    *   **Via Feishu**: Send `恢复任务 <job_id>` in the same chat. The `ResumeJobCommand` loads the checkpoint, rebuilds `FeishuCallback` for the same `chat_id`, and calls `resume_from_checkpoint()`. The engine skips all completed steps and resumes from the failed one.
    *   **Via code**:
        ```python
        manager.resume_from_checkpoint(job_id="7d480543", callback=your_callback)
        ```
    *   **Note**: `workflow_name` and `workflow_params` are read from the checkpoint automatically (stored there since engine v2). For checkpoints created before this change, patch them manually:
        ```python
        import json
        with open("data/checkpoints/<job_id>.json") as f: d = json.load(f)
        d["workflow_name"] = "category_monopoly_analysis"
        d["workflow_params"] = {"url": "...", "store_id": "US"}
        d["ctx_cache"] = {}
        with open("data/checkpoints/<job_id>.json", "w") as f: json.dump(d, f)
        ```

*   **`unsupported operand type(s) for /: 'NoneType' and 'float'` in `calculate_monopoly_score`**:
    *   **Cause**: Two known patterns:
        1. `dict.get(key, default)` does not apply `default` when the key exists but its value is `None`. This affects `actual_bsr_ad_ratio`, `sales`, and `review_count` fields when the workflow cache is empty (e.g., fresh resume without `ctx_cache`).
        2. `ctx.cache` is empty on resume because old checkpoints did not save it. Later steps that depend on cache values populated by earlier steps receive `None` instead of the expected data.
    *   **Solution**: Both are fixed — `_analyze_ad_competition` and `_analyze_sales_distribution` use `or`-fallback coercion; engine now saves/restores `ctx_cache` in every checkpoint.

*   **`on_error` callback does not include `job_id` — user cannot resume**:
    *   **Cause**: Old `JobCallback.on_error(error)` signature had no `job_id` parameter.
    *   **Solution**: Signature is now `on_error(error, job_id=None)`. `FeishuCallback` prints the job_id and resume command; `MCPCallback.get_result()` returns `{"resumable": True, "job_id": "..."}` on failure.

*   **Feishu file upload fails with `40009 internal server error`**:
    *   **Cause**: Filename contained illegal characters — typically newlines (`\n`) from LLM-generated `main_keyword` strings that were not sanitised before being embedded in the filename.
    *   **Solution**: `_prepare_report_artifact` now sanitises the keyword with `re.sub(r"[^\w]", "_", raw_kw, flags=re.ASCII)[:40]`, stripping all non-ASCII-word characters including `\n`, `\r`, and Windows-reserved characters (`\ / : * ? " < > |`).

## 7. Amazon Advertising API (Ads API) Issues

*   **`404 Method Not Found` for `bidRecommendations`**:
    *   **Cause**: Attempting to use deprecated v2 endpoints.
    *   **Solution**: Ensure the client is using the modern Theme-based endpoint: `/sp/targets/bid/recommendations`.

*   **`429 Too Many Requests`**:
    *   **Cause**: Exceeding the Amazon Advertising API rate limits (TPS).
    *   **Solution**: The `AmazonAdsClient` includes built-in exponential backoff. Increase `max_retries` or ensure you are not making concurrent calls for the same profile in a tight loop.

*   **`415 Unsupported Media Type` or `Cannot consume content type`**:
    *   **Cause**: Amazon Advertising API v5.0 strictly requires specific vendor media types in `Content-Type` and `Accept` headers.
    *   **Solution**: Ensure headers are set to `application/vnd.spthemebasedbidrecommendation.v5+json`. If failure persists, try `application/json` for `Content-Type` while keeping the vendor string for `Accept`.

*   **`400 Bad Request: An unknown scope was requested` during OAuth**:
    *   **Cause**: Your LWA Application has not been granted "Advertising API" access in the Amazon Ads console.
    *   **Solution**: Visit [Amazon Ads API Solutions](https://advertising.amazon.com/api-solutions) and request API access for your Client ID. Simply having an LWA app is not enough.

*   **`401 Unauthorized` or `Invalid Profile ID`**:
    *   **Cause**: The `AMAZON_ADS_PROFILE_ID_{STORE}` in your `.env` does not belong to the account authorized by the Refresh Token.
    *   **Solution**: Run `scripts/setup_amazon_ads.py` to list all valid Profile IDs for your authorized account and verify them against your `.env` settings.

## 8. Ad Diagnosis DataCache / Redis Issues

*   **All `_ensure_*` fetchers re-download data on every run even though nothing changed**:
    *   **Cause**: `REDIS_URL` is not set in `.env`, so `DataCache` falls back to the JSON-file backend which does not persist across process restarts.
    *   **Solution**: Set `REDIS_URL=redis://localhost:6379` (or your Redis instance URL) in `.env`. On next run all seven `_ensure_*` fetchers will write to Redis with TTL and re-runs within the TTL window will skip the API call. Verify with `redis-cli keys "aws:cache:ad_diag:*"`.

*   **Re-run returns stale data (e.g., shows old campaign list after you added campaigns in Seller Central)**:
    *   **Cause**: The L2 Redis entry has not expired yet (TTL: 1h for campaigns/performance, 30min for change history).
    *   **Solution**: Delete the specific key to force a fresh fetch:
        ```bash
        # Replace "default" with your tenant_id and "US" with store_id
        redis-cli del "aws:cache:ad_diag:default:US:campaigns"
        redis-cli del "aws:cache:ad_diag:default:US:change_history:30"
        # Delete all ad_diag keys for this tenant/store
        redis-cli --scan --pattern "aws:cache:ad_diag:default:US:*" | xargs redis-cli del
        ```
    *   **Alternative**: Run the test with `--reset` flag which clears the step checkpoint; the `_ensure_*` L1 (`ctx.cache`) is reset automatically. This does NOT clear the Redis L2 — delete the Redis keys separately if you need truly fresh data.

*   **Multi-user: User B sees User A's campaign data**:
    *   **Cause**: `ctx.tenant_id` is `"default"` for all users (single-user mode). In multi-user deployments the Auth middleware must populate `tenant_id` with a unique per-seller identifier.
    *   **Solution**: Wire `UnifiedRequest.tenant_id` from JWT/API key in the Auth middleware (Ext Point #1). The `_l2_key` helper in `ad_diagnosis.py` already prefixes every key with `{tenant_id}:{store_id}` — no further changes needed once `tenant_id` is populated correctly.

*   **`redis.exceptions.ConnectionError: Error 111 connecting to localhost:6379`**:
    *   **Cause**: Redis is not running or `REDIS_URL` points to a wrong host/port.
    *   **Solution**: `DataCache` automatically falls back to the JSON-file backend and logs `[cache] Failed to initialize RedisBackend: ... — falling back to JsonFile`. The workflow continues normally. Start Redis (`redis-server`) or correct `REDIS_URL` to re-enable the L2 cache.

*   **`_summary_json` field missing from item in LLM prompt**:
    *   **Cause**: The `prepare_for_llm` ProcessStep (Stage 7a) was excluded — either `no_llm=True` was set (both `prepare_for_llm` and `ad_diagnosis_llm` are skipped together) or the step failed silently.
    *   **Solution**: Check logs for `[prepare_for_llm]` step. If `no_llm=True` is intentional (data-collection-only run), `_summary_json` is never needed. For LLM runs, ensure `no_llm` is `False` or absent in the workflow config.

*   **`KeyError: '_summary_json'` or `KeyError: 'report_date'` in ProcessStep prompt rendering**:
    *   **Cause**: A non-`ad_diagnosis` workflow uses a `prompt_template` that references `{_summary_json}` or `{report_date}` without those values being present in the item or injected by `process.py`.
    *   **Solution**: `report_date` is injected automatically by `ProcessStep._run_llm()` for every workflow. `_summary_json` is specific to `ad_diagnosis` — only reference it in that workflow's prompt. For other workflows, use `{{_summary_json}}` (double-braced) if you need to show the literal text, or remove the reference.

## 9. ERP Integration Issues

*   **`LingxingClient: no valid token. Call auth.login() to authenticate.`**:
    *   **Cause**: No cached token at `config/lingxing_token.json` and `LINGXING_ACCOUNT` / `LINGXING_PASSWORD` env vars are not set.
    *   **Solution**: Set `LINGXING_ACCOUNT` and `LINGXING_PASSWORD` in `.env`. On first call `LingxingAuth.login()` will fetch a secret key, encrypt the password with AES-ECB, and save the token to `config/lingxing_token.json`. Subsequent calls load the cached token automatically.

*   **ERP tool returns empty `{}` or `[]` unexpectedly**:
    *   **Cause**: The Lingxing API returned a 401 or the token expired. The client attempts one automatic re-login on 401, but if credentials are missing the second request also fails silently.
    *   **Solution**: Check logs for `"Token expired, re-authenticating..."` or `"Lingxing API request failed"`. Ensure `.env` credentials are correct. Delete `config/lingxing_token.json` to force a fresh login.

*   **`ValueError: Unknown ERP provider 'xyz'. Available: ['lingxing']`**:
    *   **Cause**: The `provider` argument passed to an `erp_*` MCP tool does not match any registered provider.
    *   **Solution**: Confirm the provider subpackage is imported in `src/mcp/servers/erp/__init__.py` (import triggers `register_provider`). Available providers are listed in the error message.

*   **Ad Diagnosis: `stock_shortfall > 0` but no gated actions appear**:
    *   **Cause**: `stock_shortfall` is an advisory field and does not gate actions. Actions are gated only when `effective_stock_days < stock_gate_days`. If effective stock (available + receiving + catchable shipped) is above the gate threshold, no actions are downgraded even if shortfall is positive.
    *   **Solution**: Check `lp_summary.effective_stock_days` vs `lp_summary.stock_gate_days` in the item output. To tighten the gate, increase `stock_gate_days` in the workflow config (default 21).

*   **Sea freight inbound shows `catchable_shipped = 0` unexpectedly**:
    *   **Cause**: `inbound_lead_days` (default 30) is ≥ `can_sell_days`, so the shipped stock is not expected to arrive before stockout — it is excluded from effective stock.
    *   **Solution**: This is correct behavior for sea freight. Switch `inbound_lead_days=10` if the shipment is domestic US. The gated `prerequisite.note` field explains the catchability logic to the end user.

## 10. LLM Output Truncation Issues

*   **Feishu attachment file contains an incomplete / mid-sentence report**:
    *   **Cause**: The LLM hit its `max_output_tokens` ceiling before finishing the report. The 8 000-character Feishu card limit is irrelevant here — files always receive the full LLM output; truncation comes from the LLM itself.
    *   **Diagnosis**: Search logs for `"response truncated at max"` (all three providers emit this `WARNING` when `stop_reason == "max_tokens"`).
    *   **Solution**: The effective limit is `min(MAX_LLM_OUTPUT_TOKENS env, model_ceiling_from_config)`. For a longer report:
        1. Check which model is active (`GeminiProvider` logs `"max_output_tokens: N"` at startup).
        2. If the model ceiling is the bottleneck (e.g., DeepSeek 8 192), switch to a higher-ceiling model (Gemini 2.5 Flash: 65 536).
        3. If the env var is the bottleneck, increase `MAX_LLM_OUTPUT_TOKENS` in `.env` (up to the model ceiling).

*   **API error `max_tokens exceeds model limit`** after setting a large `MAX_LLM_OUTPUT_TOKENS`:
    *   **Cause**: Before the config-driven ceiling was introduced, it was possible to set `MAX_LLM_OUTPUT_TOKENS=16384` on a model that only supports 4 096 (e.g., Claude Haiku 3).
    *   **Solution**: This is now prevented — `_DEFAULT_MAX_TOKENS = min(env, model_ceiling)` at provider init time. No action needed. If you still see the error, restart the process so the provider re-initialises with the correct ceiling.

*   **Adding a new model whose output ceiling is not in config**:
    *   **Cause**: `get_max_output_tokens()` falls back to `_default` (8 192) for unknown models.
    *   **Solution**: Add an entry to the `model_limits` section of the relevant `src/intelligence/providers/config/{provider}_pricing.json`. Use the longest common prefix for the model family:
        ```json
        "model_limits": {
          ...
          "claude-sonnet-5": {"max_output_tokens": 32000}
        }
        ```
        The loader is LRU-cached — restart the process after editing the JSON.

*   **`max_output_tokens` warning appears but report looks complete**:
    *   **Cause**: The model filled exactly `max_output_tokens` tokens and happened to end at a sentence boundary (rare). The `WARNING` is always emitted when `stop_reason == "max_tokens"` regardless of content completeness.
    *   **Solution**: No action required if the content is complete. Consider raising `MAX_LLM_OUTPUT_TOKENS` slightly as a safety margin.

## 11. Canonical Error Code Reference

All platform errors map to a single `ErrorCode` enum (`src/core/errors/codes.py`). When you see an exception with a `.code` attribute in logs, use this table to identify the cause and the correct remediation.

| ErrorCode | Value | Retryable | Typical cause | Remediation |
|---|---|---|---|---|
| `AUTH_TOKEN_EXPIRED` | `auth.token_expired` | Yes (after refresh) | HTTP 401; Lingxing codes {401, "401", -1, -999}; Gemini missing private key | Refresh the token / re-authenticate; the client retries automatically |
| `AUTH_SCOPE_MISSING` | `auth.scope_missing` | No | Amazon Ads: `scope header is missing` in 401 body | Add the `Amazon-Advertising-API-Scope` header; fix in code |
| `AUTH_SCOPE_INVALID` | `auth.scope_invalid` | No | Amazon Ads: wrong profile ID or account not authorized for scope | Verify `AMAZON_ADS_PROFILE_ID_*` in `.env` matches the authorized account |
| `AUTH_REQUIRED` | `auth.required` | No | Interactive auth needed (QR scan, SMS OTP) | Follow the `INTERACTION_REQUIRED` signal — scan QR or provide OTP |
| `AUTH_IP_BLOCKED` | `auth.ip_blocked` | No | HTTP 403 generic (providers without an override); Sellersprite `ERR_GLOBAL_403` | Switch proxy / VPN; wait for IP unblock |
| `AUTH_FAILED` | `auth.failed` | No | Wrong API key (DeepSeek 401); Gemini Exchange 403 (key missing role); SP-API 403 "Access to requested resource is denied" (inactive or wrong-account authorization, missing role, deactivated developer access); LWA `invalid_client` / `invalid_grant` on SP-API token refresh | Fix the API key in `.env`; for Gemini Exchange, add the required key role. For SP-API, check the SPP Case Log and email first, then the app's roles and that the refresh token is the site-specific Seller token; quote `details["request_id"]` in support cases |
| `AUTH_SECRET_EXPIRED` | `auth.secret_expired` | No | SP-API 403 with details "The LWA secret token you provided has expired." (180-day client-secret rotation missed) | Rotate the secret in Solution Provider Portal → app → LWA credentials, update `AMAZON_LWA_CLIENT_SECRET` in `.env`, restart from a fresh shell |
| `BILLING_INSUFFICIENT` | `billing.insufficient_balance` | No | HTTP 402 (DeepSeek out of credits); Gemini Exchange HTTP 406 (Insufficient Funds) | Top up the account balance for the provider |
| `RATE_LIMITED` | `rate.limited` | Yes | HTTP 429 from any external API | Back off; use `Retry-After` header; reduce `requests_per_minute` in `config/settings.json` |
| `NOT_FOUND` | `resource.not_found` | No | HTTP 404 | Verify the resource ID / URL |
| `DUPLICATE_REQUEST` | `resource.duplicate` | No | Amazon Ads HTTP 200 with `{"code": "425"}` (duplicate report) | Deduplicate the request; check if the report was already submitted |
| `INVALID_PARAMS` | `validation.invalid_params` | No | HTTP 400/422; Feishu 234001 | Fix the request parameters — check API docs for required fields |
| `INVALID_HEADER` | `validation.invalid_header` | No | HTTP 406 (Accept) or 415 (Content-Type) — standard providers | Fix the `Content-Type` / `Accept` headers in the client |
| `FILE_TOO_LARGE` | `validation.file_too_large` | No | Feishu 234006 | Compress or split the file before uploading |
| `FILE_EMPTY` | `validation.file_empty` | No | Feishu 234010 | Check that the file was written before uploading |
| `UNAUTHORIZED_APP` | `validation.unauthorized_app` | No | Feishu 234002, 234007 | Grant the Feishu app the required drive/bitable permission in the Open Platform console |
| `SERVER_ERROR` | `server.error` | Yes | HTTP 500/502/503/504; Gemini Exchange "market not open" | Retry with exponential backoff; log and escalate if persistent |
| `TIMEOUT` | `server.timeout` | Yes | Request or poll timeout; connection reset / timeout reaching the LWA token endpoint | Retry; check network / proxy and increase timeout if the endpoint is reliably slow |
| `RESPONSE_TRUNCATED` | `content.truncated` | No | LLM `finish_reason == max_tokens` | Raise `MAX_LLM_OUTPUT_TOKENS` or switch to a higher-ceiling model |
| `PARSE_ERROR` | `content.parse_error` | No | JSON decode failure, malformed response body | Log the raw response; check if the API changed its format |
| `SOFT_BLOCKED` | `content.soft_blocked` | Yes | Anti-bot / CAPTCHA wall in scraper response | Rotate cookies/proxy; trigger `refresh_amazon_cookies` |
| `STORAGE_FULL` | `storage.full` | No | Feishu 234042 | Free up Feishu drive space or switch to R2/S3 storage backend |
| `STORAGE_ERROR` | `storage.error` | No | Feishu 234041, 232096 | Retry; if persistent, check Feishu drive permissions and quota |
| `UNKNOWN` | `unknown` | No | No mapping matched | Check raw HTTP status and response body; add a mapping to `codes.py` if this recurs |

**Quick grep to find the code in logs:**
```bash
grep "ErrorCode\|\.code =\|auth\.\|billing\.\|rate\.\|server\.\|content\." logs/aws.log | tail -50
```

**Check if a code is retryable at the Python REPL:**
```python
from src.core.errors import ErrorCode, is_retryable, is_auth_error, default_retry_after
code = ErrorCode.AUTH_TOKEN_EXPIRED
print(is_retryable(code), is_auth_error(code), default_retry_after(code))
# True True 0.0
```

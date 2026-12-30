# LiteLLM gateway

LiteLLM proxy v1.115.1 with Postgres, routing to self-hosted vLLM servers.

## Setup

1. Edit the lines marked `CHANGE` in `config.yaml` (model names and vLLM addresses).
2. Create a `.env` file in this folder. Do not commit it.

   ```bash
   LITELLM_MASTER_KEY=sk-<random>
   LITELLM_SALT_KEY=sk-<another-random>   # never change after first start
   POSTGRES_PASSWORD=<random-hex>
   VLLM_API_KEY=<key, or any dummy value>
   ```

   Generate each random value with `openssl rand -hex 32`.

3. Start it:

   ```bash
   docker compose up -d
   ```

4. Open `http://localhost:4000/ui` and log in as `admin` with the master key.

## Limit key creation for internal users

- `key_policy.py` enforces it: only key name and models, and type AI APIs.
- `nginx/` hides the other form fields, and every Playground tab except Chat.
  It also hides LiteLLM news on Home and the extra workspaces in the dropdown.
  Admins still see everything.
- Defaults and limits for new keys are in `config.yaml`.

Keep the folder structure as it is. Recheck the form and tabs after upgrading LiteLLM.

## Limit pages for internal users

Run once after the first start. Admins still see every page.

```bash
curl -X PATCH "http://localhost:4000/update/ui_settings" \
  -H "Authorization: Bearer <master-key>" \
  -H "Content-Type: application/json" \
  -d '{"enabled_ui_pages_internal_users": ["api-keys", "llm-playground", "new_usage", "logs", "teams"]}'
```

## Branding

- Logo and tab icon: replace the PNG files in `branding/`, then raise `?v=1` to
  `?v=2` in `nginx/custom-ui.css` so browsers load the new images.
- Tab title: `sub_filter` line in `nginx/default.conf`.
- Colours: end of `nginx/custom-ui.css`.

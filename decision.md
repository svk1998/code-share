# Decision Models (Jev-class) — Oct 2026

Oct 21, 2026 · @Shiv

## At a glance

Decision models (TypeSafe calls them **System One** models) return a typed answer with calibrated probabilities instead of text: a choice among options, a yes/no probability, or a score on a scale. TypeSafe's Jev started the class on Sep 15, 2026. By Oct 16, 2026, OpenRouter listed 22 decision models from 13 makers on one shared API.

Jev still carries most real traffic, but it no longer leads on quality. On the independent JevBench board (updated Oct 20, 2026), nine open-weights models score above Jev 1.13's 77.1 Capability, led by Chon-1.0-12B at 85.3. Most are Gemma 4 or Qwen 3.5 checkpoints read out from answer-letter logits in one forward pass.

Hugging Face is where most of the action is: a search for "jev" returns about 400 repos. vLLM Semantic Router's open d3 (27B) ranks first of 149 text entries on the Jev Decision Index, and vLLM's main branch now serves it natively.

**How to read the tables**

- **Input**: Text, or Text + images. Cloudflare's Clef Omni also takes audio and video.
- **Capability** (JevBench / ImageJevBench, 0–100) = mean of Intelligence (chance-corrected accuracy) and Calibration. "Jev-class" = within 2× Jev's cost and latency.
- **Open** = downloadable weights; licences vary. **Closed** = API only.
- Sizes are total parameters; "A" = active parameters for MoE models.

## Hosted (closed) decision models

All of these are sold as hosted APIs; only Perplexity also publishes its weights and parameter counts. Most run on OpenRouter's shared Decisions API, bill input tokens only, and return outputs free.

| Model | Maker | Released | Input | Price | Performance (reported) | Notes |
| --- | --- | --- | --- | --- | --- | --- |
| [Jev 1.14](https://openrouter.ai/docs/guides/community/jev) | TypeSafe AI | Oct 14, 2026 | Text + images (images in preview) | $0.042 / M input | JevBench 75.0; ImageJevBench 60.2 | 262K context; adds Box (locate a target in an image); up to 255 options |
| [Jev 1.13](https://typesafe.ai/blog/introducing-system-one-models-and-jev) | TypeSafe AI | Sep 15, 2026 | Text + images (images in preview) | $0.042 / M input | JevBench 77.1 (I 63.6, C 90.6); Typed Decisions 0.727; ImageJevBench 72.4 | The original; 70–500 ms per call; \~959M requests/week |
| [meraGPT Decider 1](https://huggingface.co/datasets/LocalLLaMA/typed-decisions) (sd-1) | meraGPT | 2026 | Text | $0.03 / M input | Typed Decisions **0.768**, top zero-shot score on that board | 526 ms median; TypeSafe-compatible /v1/systemone |
| [Decider V1.2](https://openrouter.ai/models) (27B) | Perplexity | Oct 16, 2026 | Text + images | $0.02 / M input | V1.1: 80/82 in a head-to-head test; Typed Decisions 0.753 | Apache-2.0 weights on Hugging Face; #3 by usage |
| Decider Flash V1.2 (4B) | Perplexity | Oct 16, 2026 | Text + images | $0.01 / M input | JevBench 62.5 (self-hosted copy) | Low-cost sibling, same API |
| [d1 / d1-ultra](https://openrouter.ai/liquid/d1-ultra/providers) | Liquid AI | Oct 1 / Oct 15, 2026 | Text + images | $0.02 / M (d1); $0.042 / M (ultra) | d1: Typed Decisions 0.742; d1-ultra tops Artificial Analysis Decision Index v1.0 (65.2) | 66K / 33K context; open d1-3B and d1-omni-600M siblings |
| [Mercury Decide](https://openrouter.ai/inception/mercury-decide/providers) | Inception | Sep 30, 2026 | Text (images per OpenRouter's Oct 16 list) | $0.02 / M (50% off); free tier | 76/82; Inception claims wins over Jev on JevBench and LegalBench | Diffusion LM; up to 14 decisions/s; 66K context |
| [Celeris-1 Decision](https://benchlm.ai/md/decision-models.md) | Celeris | Oct 8, 2026 | Text, JSON + images | $0.04 / M input | Vendor: 80.0% on 22 jev-bench sets (Decider 79.0, Jev 73.1); ImageJevBench 58.1 | Hosted diffusion model; optional one-line explanations; 67 ms median |
| [GLiDE](https://benchlm.ai/md/decision-models.md) | Fastino | Sep 30, 2026 | Text | $0.15 / M input | Vendor: Decision Index 0.2.1 64.81 vs Jev 57.91 | "Thinking" decision model: reasons internally on uncertain cases |
| [GPT-6 Luna Decisions](https://openrouter.ai/docs/guides/community/jev) | OpenAI | By Oct 2026 | Text + images | \~$0.18 per 1k image decisions | 76/82; ImageJevBench 62.9 | #5 by usage |
| [Microsoft Decision-1](https://dev.to/akartit/microsoft-decision-1-vs-every-decision-model-on-openrouter-6th-of-14-42l1) | Microsoft | Oct 2026 | Text | \~$0.0000036 per question | 75/82 (6th of 14) |  |
| Solar Decide / Flash | Upstage | 2026 | Text |  | Solar Decide 66/82 |  |
| [kettei-fat / kettei-chub](https://benchmarkheaven.com/image-jev-bench) | Sqwish | Oct 2026 | Text + images | $0.011 / $0.0073 per 1k decisions | ImageJevBench #1 (75.9) and 66.5 | Best image decision scores of any system |
| Sage 1.4 | Levanto Labs | Oct 2026 | Text + images (beta) | $0.079 per 1k decisions | ImageJevBench 75.8 |  |
| Wity-1 | AlphaNimble | Oct 2026 | Text + images | $0.0087 per 1k decisions | ImageJevBench 74.0 | Too slow for Jev-class (2.7 s median) |
| Snap | Subquadratic | 2026 | Text |  | Vendor: Decision Index 0.2.1 61.70 vs Jev 57.90 | Self-run, not on the public board |

Also serving decision models: Nace.AI (Drex v2.0, #8 by usage), ScaleDown (Classify-1), Together, Hanzo (Kai) and Tev1. The 82-question head-to-head is one developer's test, so treat its scores as indicative.

## Open-weights decision models

Open models now beat Jev on JevBench: nine score above Jev 1.13's 77.1, and the top four run on 12B–31B backbones. Scores are from [JevBench](https://benchmarkheaven.com/jev-models) board v1.7.46 (Oct 20, 2026; 1,500 decisions each) unless marked. Cost per 1,000 decisions is the benchmark's estimate for self-hosting on its GPU.

| Model | Maker | Base model (size) | Input | JevBench Capability (I / C) | Cost / 1k decisions | Licence / notes |
| --- | --- | --- | --- | --- | --- | --- |
| Chon-1.0-12B | Undisclosed | Undisclosed (12B) | Text | **85.3** (79.9 / 90.8) | $0.050 | Current #1 |
| basal-omni-1.0-ultra | Remek Kinas | Gemma 4 31B + LoRA | Text + images | 82.5 (74.1 / 91.0) | $0.045 | Apache-2.0; ImageJevBench 60.6 |
| [Quyet-1.0-Large](https://huggingface.co/chinhnc/Quyet-1.0-Large) | Chinh Nguyen | Gemma 4 31B | Text | 81.7 (73.4 / 90.0) | $0.045 | Family also has Medium (Qwen3.5-4B, 59.2), Small-EN (ModernBERT, 39.5), Tiny |
| [Jeff-1.0-Large](https://arxiv.org/pdf/2610.17205) | Harvard / Kempner | Gemma 4 31B + LoRA | Text | 81.5 (71.9 / 91.1) | $0.049 | OpenDecisions 84.4 vs Jev 80.1; \~5 GPU-hours to train; 27B, 12B and 4B siblings |
| metask-jev-rain-31B v3 | Metask | Undisclosed (31B) | Text | 79.6 (72.6 / 86.6) | $0.049 | 12B (77.9) and 4B (66.0) siblings |
| decisio v0.8.0 | Undisclosed | Frozen Gemma 4 31B, FP8 | Text | 79.6 (70.4 / 88.7) | $0.041 | No training; 47 ms on-GPU median |
| deck-31B | krishna765 | Frozen Gemma 4 31B, FP8 | Text | 77.6 (73.0 / 82.2) | $0.048 | No training |
| *Jev 1.13 (closed reference)* | *TypeSafe AI* | *Undisclosed* | *Text + images* | *77.1 (63.6 / 90.6)* | *$0.032 (API)* | *Jev 1.14 scores 75.0* |
| René-1 31B | salfatigroup | Gemma 4 31B, full fine-tune | Text | 76.0 | $0.063 |  |
| H2O-Lightning-4B v1.1 | H2O.ai | Qwen3.5-4B | Text + images | 75.0 (60.0 / 90.0) | $0.021 | Apache-2.0; best 4B model; stock vLLM; ImageJevBench 60.4 |
| Surogate Rune 26B-A4B v3 | Surogate | Gemma 4 26B-A4B | Text + images | 73.5 | $0.048 | ImageJevBench 64.8 |
| Bobcat Flash 1.2 | Undisclosed | Gemma 4 26B-A4B + LoRA | Text | 73.5 | $0.048 |  |
| Torchcast Decision 4B v1.2 | Torchcast AI | Undisclosed (4B) | Text | 72.6 | $0.015 | 12B sibling scores 71.7 |
| [decider-12b v2](https://github.com/Mapika/decider) | Mapika | Gemma 4 12B | Text | 72.5 | $0.026 | Apache-2.0; trained on \~95 datasets; 4B (64.9) and 2B (44.6) variants |
| Xor 26B-A4B | Juspay | Gemma 4 26B-A4B | Text | 72.4 | $0.044 |  |
| [Winnow-12B](https://huggingface.co/EldanRing/Winnow-12B) | EldanRing | Gemma 4 12B | Text + images | 71.2 | $0.028 | ImageJevBench 50.0 |
| Cygnet | blockbrain | Frozen Gemma 4 12B | Text | 70.9 | $0.028 | No training |
| [Eikos-27B](https://huggingface.co/caiovicentino1/Eikos-27B) | Caio Vicentino | Qwen3.8-27B | Text | OpenDecisions 83.1 |  | Finance and trading focus |
| [AutoJev-27B](https://huggingface.co/denis-pplx/autojev-27b) | denis-pplx | Qwen3.8-27B | Text + images | OpenDecisions 80.5; ImageJevBench 62.1 |  |  |
| [Clef / Clef-Flash](https://huggingface.co/Cloudflare/clef) | Cloudflare | Qwen3.8-27B / Qwen3.5-9B | Text + images | Clef OpenDecisions 74.4; Clef-Flash 63.8 | $0.059 (Flash) | Also hosted; Clef-Omni adds audio and video |
| pplx-decider-flash-v1.2 | Perplexity | Qwen3.5-4B, full fine-tune | Text | 62.5 | $0.015 |  |
| Diffusion Jev | Community | DiffusionGemma 26B-A4B | Text | 58.1 | $0.048 | Diffusion-LM backbone |
| [SemIf](https://github.com/TheoLeeCJ/SemIf) | TheoLeeCJ | Qwen3.5-4B, no training | Text | 55.4 | $0.017 | MIT; runs in the browser (WebGPU), CUDA and MLX |
| d1-3B / d1-omni-600M | Liquid AI | LFM (3.1B / 587M) | Text + images | 49.5 (d1-3B) | $0.044 | LFM Open License v1.0 |
| Nemotron Diffusion 8B | Community | Nemotron-Labs-Diffusion-8B | Text | 47.5 | $0.030 | Diffusion-LM backbone |
| [kev](https://github.com/jaredpalmer/kev) | Jared Palmer | Qwen 0.5B–8B + LoRA | Text | 44.0 (4B preview) | $0.014 | Drop-in for TypeSafe's /v1/systemone API |
| [Laya](https://github.com/NandhaKishorM/laya) | NandhaKishorM | 421M, non-autoregressive | Text (100+ languages) |  |  | Apache 2.0; \~33 ms on a T4 |
| Certo v1 | AltSlate Labs | ModernBERT-large | Text | 43.2 | $0.0013 | Encoder; among the cheapest per decision |

The full board ranks 192 open-weights systems; this table keeps the leaders and the notable small or unusual ones. OpenDecisions scores come from a separate 2,352-question set and are not directly comparable with JevBench.

## vLLM Semantic Router: Decision 3.0 (d3 family)

[Decision 3.0](https://huggingface.co/vllm-sr/d3) is the strongest open family on the community Jev Decision Index: d3 (27B) ranks first of 149 text entries at 66.3 and first of 33 on the vision board at 71.3. All sizes are Apache-2.0 and read text or JSON plus images and video, answering choice, yes/no and score questions in one call.

| Model | Size | Base model | Input | Jev Decision Index 0.3.2 (text) | Typed Decisions accuracy | Notes |
| --- | --- | --- | --- | --- | --- | --- |
| [d3](https://huggingface.co/vllm-sr/d3) | 26.1B (incl. 0.46B vision encoder) | Qwen3.8-27B | Text/JSON + images + video | **66.3** (#1 of 149); vision 71.3 (#1 of 33) | 0.749 | 54 ms text, 290 ms image, 500 ms 10-s video on one MI325X; 27 req/s at p99 < 1 s; Perception Test 77.4 |
| d3-turbo | 26B | Undisclosed | Text/JSON + images + video |  | 0.736 | Runs on its own runtime; vLLM does not load it yet |
| [d3-flash](https://huggingface.co/vllm-sr/d3-flash) | 9B | Qwen3.5-9B | Text/JSON + images + video | 55.8 | 0.717 | 32,768-token input limit; a 4.9 GB compressed build exists |
| [d3-mini](https://huggingface.co/vllm-sr/d3-mini) | 4B | Undisclosed | Text/JSON + images + video |  | 0.743 | +10.7 over Decision 2.0's 4B; a W4A16 AutoRound quant is on HF |
| d3-nano | 2B | Undisclosed | Text/JSON + images + video |  | 0.629 |  |
| [d3-lite](https://huggingface.co/vllm-sr/d3-lite) | 0.8B | Undisclosed | Text/JSON + images + video |  | 0.531 | +16.4 over Decision 2.0's 0.8B |
| [d3-edge](https://huggingface.co/vllm-sr/d3-edge) | 0.6B | Undisclosed | Text/JSON + images + video |  | 0.425 | Smallest size |
| Decision 2.0 (previous generation) | 27B down to 0.6B, incl. Lux 9B | Qwen3.5 lineage | Text | 55.9 (27B) |  | Lux 9B scores 61.6 on JevBench |

**How to run it**

- **vLLM**: `vllm serve vllm-sr/d3` answers on `/v1/systemone` with no conversion. Support landed on vLLM main on Oct 14, 2026 ([PR #61565](https://github.com/vllm-project/vllm/pull/61565)), so use a nightly; v0.31.0 does not include it.
- **vLLM Semantic Router Engine mode**: `vllm-sr serve -e vllm-sr/d3-flash` (dev channel). Batching is on by default and gives about 1.5× AutoModel's throughput.
- **Transformers**: `AutoModel.from_pretrained("vllm-sr/d3", trust_remote_code=True)`, then `model.system_one(state=..., questions=..., images=..., videos=...)`.
- **llama.cpp**: ggml-org published GGUFs of d3 and d3-flash when llama.cpp added support.
- **Memory**: d3 peaked at 62–65 GiB per replica on an MI325X, so a 48 GB GPU needs an FP8 or 4-bit build; d3-flash (9B) fits unquantized.

## More decision models on Hugging Face

Beyond the tables above, these are the notable open checkpoints, listed roughly by their best independent score. "Typed Decisions" is the Hugging Face official benchmark (400 cases, zero-shot unless marked).

| Model | Maker | Size / base | Input | Licence | Best independent score | Notes |
| --- | --- | --- | --- | --- | --- | --- |
| [JEV-27B-VL](https://huggingface.co/autotrust/JEV-27B-VL) | AutoTrust AI Lab | 28B; Qwen3.8-27B + System-1 adapter | Text + images | Apache-2.0 | #1 of 20 on Decision Index 0.3 vision board (69.8); Typed Decisions 0.688 | \~2M downloads/month; 256K context; up to 256 options; optional "System 2" thinking path |
| JEV-27B / JEV-9B / JEV-35B / GEV-26B-Decide | AutoTrust AI Lab | 9B–35B (Qwen / Gemma 4) | Text | Apache-2.0 (27B) | JEV-27B six-benchmark mean 84.07 vs Jev 83.85 (vendor run) | JEV-9B has \~306k downloads |
| [Perplexity Decider v1 / v1.1 / v1.2](https://huggingface.co/perplexity-ai/pplx-decider-v1.1-27b) | Perplexity | 27B; Qwen3.8-27B (Flash: 4B) | Text + images | Apache-2.0 | Decision Index 0.3.2: 62.8 (v1.1); Typed Decisions 0.753 | Same models as the hosted API |
| [Darwin-27B-ZTC](https://huggingface.co/FINAL-Bench/Darwin-27B-ZTC) (v2, v5) | VIDRAFT / FINAL-Bench | 27B; Darwin-27B-RSI | Text | Not stated | Typed Decisions 0.743; v2 #1 of 102 on the S1MB board | v5 was trained on the benchmark's train split (0.81, not comparable) |
| [Amos 1 medium / large](https://huggingface.co/mukaddamzaid/amos-1-large) | mukaddamzaid | 9B / 27B | Text | Open | Typed Decisions 0.7645 / 0.761 (self-reported) | Best open zero-shot scores on that board |
| [linne-oak 1.0](https://huggingface.co/PNPM244/linne-oak-1-0) | PNPM244 | 31B | Text | Open | Typed Decisions 0.739 (self-reported) |  |
| [openjev](https://huggingface.co/openjev/openjev) | openjev | 27B | Text | Open | Typed Decisions 0.728 |  |
| [Clef / Clef-Flash / Clef-Omni](https://huggingface.co/Cloudflare/clef-omni) | Cloudflare | 27B / 9B / 35B | Text + images; Omni adds audio and video | Open | Typed Decisions 0.728 / 0.710 / 0.673 | Also hosted on Workers AI and OpenRouter |
| Solomon v1.1 | DoccyHealth | 27B | Text + images | Not stated | Decision Index vision 66.8 |  |
| Xor 1.2 | Juspay | 35B-A3B | Text + images | Not stated | Decision Index vision 64.3 | Text sibling Xor 26B-A4B scores 72.4 on JevBench |
| [AnyJev](https://github.com/nokia-applied-research/AnyJev) | Nokia Applied Research | Method; best on Gemma 4 31B | Text | Open code | Decision Index 0.3.2: 60.2 | Turns any LLM into a decision model |
| [NeoHorse-Jev-4B](https://huggingface.co/TokenRhythm/NeoHorse-Jev-4B) | TokenRhythm | 4B | Text + images | Not stated | ImageJevBench 57.6 | GGUF build available |
| [Open-Jev 2B / 9B / 27B](https://huggingface.co/ZefanCai/Open-Jev-27B-v1.1) | Zefan Cai | Qwen 2B–27B | Text | Not stated | OpenDecisions 71.3 (27B) |  |
| [OpenDecider nano / small / medium / large](https://huggingface.co/manjunathshiva/opendecider-small) | manjunathshiva | 400M encoder to 80B-A3B | Text | Open | Typed Decisions 0.671 (small, zero-shot) | "-td" variants trained on the benchmark split |
| Bosun v3.1 | Hanno Labs | 1.7B / 0.6B (Qwen3) | Text | Open | #1 and #2 on DecisionBench's applied suite (vendor) |  |
| [ProKope-421M](https://huggingface.co/ProKope-AI/ProKope-421M) | ProKope-AI | 421M | Text | Not stated | Typed Decisions 0.71–0.72 | Specialist; 8K-context variant |
| Jev-Style Decision (0.8B / 2B) | chaoliangUNSW | Qwen3.5 0.8B / 2B | Text | Not stated |  | GGUF and MLX builds for laptops |
| [open-jev-deberta-v3-large](https://huggingface.co/com-kotobalabs/open-jev-deberta-v3-large) | Kotoba Labs | 0.4B encoder | Text | Not stated |  | CPU-friendly |

Two high Typed Decisions scores, Decider-4B (0.8205) and Arbiter-4B (0.817), come from models fine-tuned on that benchmark's own train split, so they are left out of the ranking.

## Text + image decision models

Image decisions lag text: the best image score is 75.9, against 85.3 on text, and closed APIs hold the top spots. The best open image model is Imajev-4B at 68.0. Scores are from [ImageJevBench](https://benchmarkheaven.com/image-jev-bench) v0.3.0 (built Oct 17, 2026; 2,441 items on 2,160 images).

| Rank | System | Maker | Access | Base model (size) | Capability (I / C) | Cost / 1k decisions |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | kettei-fat | Sqwish | Closed | Undisclosed | **75.9** (67.3 / 84.4) | $0.011 |
| 2 | Sage 1.4 + images (beta) | Levanto Labs | Closed | Undisclosed | 75.8 (68.1 / 83.5) | $0.079 |
| 3 | Jev 1.13 + images (preview) | TypeSafe AI | Closed | Undisclosed | 72.4 (59.9 / 85.0) | $0.16 |
| 4 | Autoloops – Gemma 4 31B | Hosted API | Closed | Gemma 4 31B | 68.3 (49.7 / 87.0) | $0.083 |
| 5 | Imajev-4B | Community | **Open** | Qwen3.5-4B | 68.0 (49.9 / 86.1) | $0.038 |
| 6 | imajev 9B | mohit67890 | **Open** | Qwen3.5-9B | 67.1 (48.3 / 85.8) | $0.089 |
| 7 | kettei-chub | Sqwish | Closed | Undisclosed | 66.5 (47.8 / 85.2) | $0.0073 |
| 8 | Surogate Rune 26B-A4B v3 | Surogate | **Open** | Gemma 4 26B-A4B | 64.8 (44.8 / 84.8) | $0.058 |
| 9 | GPT-6 Luna Decisions | OpenAI | Closed | Undisclosed | 62.9 (45.0 / 80.7) | $0.18 |
| 10 | AutoJev-27B | denis-pplx | **Open** | Qwen3.8-27B | 62.1 (37.6 / 86.7) | $0.054 |
| 11 | basal-omni-1.0-ultra | Remek Kinas | **Open** | Gemma 4 31B | 60.6 (51.5 / 69.6) | $0.085 |
| 12 | H2O-Lightning-4B | H2O.ai | **Open** | Qwen3.5-4B | 60.4 (44.9 / 76.0) | $0.078 |
| 13 | Jev 1.14 + images (preview) | TypeSafe AI | Closed | Undisclosed | 60.2 (49.9 / 70.5) | $0.16 |
| 17 | Clef | Cloudflare | **Open** | Qwen3.8-27B | 58.1 (47.4 / 68.8) | $0.18 |
| 24 | Clef-Flash | Cloudflare | **Open** | Qwen3.5-9B | 52.2 (37.3 / 67.2) | $0.084 |
| 30 | d1-3B | Liquid AI | **Open** | LFM (3.1B) | 47.8 (16.3 / 79.3) | $0.034 |

Wity-1 (AlphaNimble, closed) scores 74.0 but misses the latency cap at 2.7 s per decision. A general LLM, GPT-5.6 Luna, reaches 76.8 at 2.7× Jev's cost and 5.4× its latency. Even the leaders score only about 24 on spatial-layout questions, so test those cases yourself.

## Benchmarks and real-world usage

No single benchmark settles the ranking; the independent boards below disagree in places, so check the one closest to your task.

| Benchmark | Run by | Size | What it measures | Current leader |
| --- | --- | --- | --- | --- |
| [JevBench](https://benchmarkheaven.com/jev-models) | Benchmark Heaven (independent) | 1,500 decisions per system; 192 open systems ranked | Intelligence + calibration, with cost and latency caps relative to Jev | Chon-1.0-12B (85.3) |
| [ImageJevBench](https://benchmarkheaven.com/image-jev-bench) | Benchmark Heaven | 2,441 items on 2,160 images | Same scoring on screenshots, receipts, charts, diagrams, counting | kettei-fat (75.9) |
| [Jev Decision Index 0.3.2](https://huggingface.co/vllm-sr/d3) | multimodalart (Hugging Face Space) | 140,178 public requests plus private tests; 149 text and 33 vision entries | Five skill areas from tools to human judgment | d3 (66.3 text, 71.3 vision) |
| [Typed Decisions](https://huggingface.co/datasets/LocalLLaMA/typed-decisions) | LocalLLaMA (HF official benchmark) | 400 cases, 2,000 decisions, five per request | Accuracy, KL from gold, Brier, ECE; zero-shot and fine-tuned tables kept apart | meraGPT Decider 1 (0.768) |
| [OpenDecisions](https://arxiv.org/pdf/2610.17205) | Harvard / Kempner Institute | 2,352 questions, 11 families, 23 languages | Capability; tracks JevBench rankings (Spearman 0.90) | Jeff-1.0-Large (84.4) |
| Artificial Analysis Decision Index v1.0 | Artificial Analysis | 13 decision models | Accuracy and non-hallucination across tasks | d1-ultra (65.2) |
| S1MB | hotchpotch (HF Space) | 102 decision engines | Borda and task-average ranking | Darwin-27B-ZTC-v2 |
| [DecisionBench](https://pt.linkedin.com/in/joselfpereira) | Hanno Labs | 43 tasks, 23,900 rows, 28 domains | Yes/no, choice and ordinal scoring, reported per task | Bosun v3.1 (vendor) |
| [TypeSafe workflow evals](https://typesafe.ai/blog/introducing-system-one-models-and-jev) | TypeSafe (vendor) | 4 workflows | Agreement with frontier LLMs; source of the 193.6× faster claim | Jev |

**Where Jev still wins.** On knowledge-heavy multiple choice (MMLU, MMLU-Pro, BoolQ and others), Jev scores 92.9 macro accuracy against 88.8 for the best open model. It is also steadier when answer options are reordered: 2.6–5.4% of answers flip, against 12–34% for some open systems.

**Usage.** OpenRouter's request rankings show Jev 1.13 at 959M requests and Jev 1.14 at 194M, far ahead of everyone else. The most-used alternative is Perplexity Decider V1.1 at 45.4M, then GPT-6 Luna Decisions, Mercury Decide and Nace.AI's Drex at 23–26M each. Usage measures adoption, not accuracy.

## Self-hosting notes

You don't need a special architecture to match Jev on-prem. [Harvard / Kempner researchers](https://arxiv.org/pdf/2610.17205) showed an instruction-tuned Gemma 4 31B, read from its answer-letter logits in one forward pass, scores 79.6 on OpenDecisions against Jev's 80.1. A 400-step LoRA run (about 5 GPU-hours on 4× H200) lifts it to 84.4.

- **Recipe**: send state, question and lettered options as a chat prompt with thinking off. Softmax the option-letter logits at the last position, then fit one temperature per question type. Their recipe handles up to 16 options; Jev and Decider take up to 255.
- **Calibration matters**: temperature scaling alone raised zero-shot Gemma 4 31B from 72.9 to 79.6 Capability.
- **Backbone size**: zero-shot accuracy climbs steeply up to about 4B and nears Jev between 12B and 31B. Instruction-tuned checkpoints beat base models by about 15 points.
- **Serving**: llama.cpp merged a /v1/systemone endpoint on Oct 2, 2026; vLLM main serves vLLM-SR's d3 family natively on /v1/systemone since Oct 14 (nightly builds only); several leaders run on stock vLLM; decisio and deck-31B serve frozen FP8 weights.
- **Hardware (approximate)**: a 31B dense model in FP8 needs about 31 GB for weights, so it fits one 48 GB GPU such as an L40S with KV-cache headroom. 4B models measure 20–60 ms per decision on-GPU.
- **Licences**: Apache-2.0 for H2O-Lightning-4B, basal-omni, decider and Laya; MIT for SemIf; LFM Open License for Liquid d1-3B. Many board entries state no licence, so check the model card before commercial use.

## Caveats and sources

This is a snapshot as of Oct 21, 2026; new decision models and board revisions land weekly. Vendor claims (TypeSafe's speed multiples, Inception's wins over Jev) are not independently verified. Sources disagree on whether Mercury Decide accepts images. Self-hosted costs are the benchmark's own GPU estimates.

**Sources**

- [Introducing System One Models & Jev — TypeSafe AI](https://typesafe.ai/blog/introducing-system-one-models-and-jev)
- [Jev documentation and other decision models — OpenRouter](https://openrouter.ai/docs/guides/community/jev)
- [Decision model rankings — OpenRouter](https://openrouter.ai/rankings/decisions)
- [OpenRouter models list (decision models)](https://openrouter.ai/models)
- [Mercury Decide — OpenRouter](https://openrouter.ai/inception/mercury-decide/providers)
- [Liquid AI d1-ultra — OpenRouter](https://openrouter.ai/liquid/d1-ultra/providers)
- [JevBench leaderboard v1.7.46 — Benchmark Heaven](https://benchmarkheaven.com/jev-models)
- [ImageJevBench v0.3.0 — Benchmark Heaven](https://benchmarkheaven.com/image-jev-bench)
- [Releasing the Inner Jev: A Simple Recipe for Open Decision Models (arXiv 2610.17205)](https://arxiv.org/pdf/2610.17205)
- [JevBench: An Open Evaluation Framework for Typed Decision Models (preprint)](https://www.preprints.org/manuscript/202610.0181)
- [Microsoft Decision-1 vs every decision model on OpenRouter — DEV Community](https://dev.to/akartit/microsoft-decision-1-vs-every-decision-model-on-openrouter-6th-of-14-42l1)
- [Awesome System One — GitHub](https://github.com/andyrewlee/awesome-system-one)
- [Inception releases Mercury 3 (Mercury Decide claims) — Unite.AI](https://www.unite.ai/?p=489882)
- [Decisions, Decisions: decision models besides Jev — Forbes](https://www.forbes.com/sites/ronschmelzer/2026/10/12/decisions-decisions-a-guide-to-the-new-wave-of-ai-decision-models-besides-jev/)
- [Jev Decision Index — AI Weekly](https://aiweekly.co/alerts/jev-decision-index-ranks-30-open-weight-decision-models)
- [JevBench v1.3.0 discussion — Zeli / Hacker News](https://zeli.app/story/49800574)
- [vllm-sr/d3 model card (Decision 3.0) — Hugging Face](https://huggingface.co/vllm-sr/d3)
- [vllm-sr/d3-flash — Hugging Face](https://huggingface.co/vllm-sr/d3-flash)
- [d3-flash serving recipe — vLLM Recipes](https://recipes.vllm.ai/vllm-sr/d3-flash)
- [d3 and d3-flash compressed — TurinTech](https://www.turintech.ai/blog/d3-and-d3-flash-compressed-with-artemis)
- [autotrust/JEV-27B-VL — Hugging Face](https://huggingface.co/autotrust/JEV-27B-VL)
- [Typed Decisions leaderboard — Hugging Face](https://huggingface.co/datasets/LocalLLaMA/typed-decisions)
- [Hugging Face model search: "jev"](https://huggingface.co/models?search=jev)
- [Best AI decision models — BenchLM](https://benchlm.ai/md/decision-models.md)
- [Darwin-27B-ZTC analysis — PyTorch Korea](https://discuss.pytorch.kr/t/jev-5-1-ztc/12136)

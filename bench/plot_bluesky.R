#!/usr/bin/env Rscript
# Bluesky Jetstream NDJSON benchmark comparison chart (60k events, 28.4 MB).
# Compares single-core and multi-core throughput for default GHC SIMD (+simd)
# and optional C Stage 1 (talos +c-simd) against Haskell and cross-ecosystem baselines.
# Usage: Rscript bench/plot_bluesky.R [output_png]

suppressPackageStartupMessages({
  library(ggplot2)
})

args <- commandArgs(trailingOnly = TRUE)
out_png <- if (length(args) >= 1) args[1] else "docs/bluesky-benchmarks.png"
dir.create(dirname(out_png), showWarnings = FALSE, recursive = TRUE)

df <- data.frame(
  panel = c(
    rep("Single-Core — Query B1 (Post Replies + Engagement)", 10),
    rep("Single-Core — Query B2 (GROUP BY collection, split create/delete)", 9),
    rep("Multi-Core — Query B1 (Post Replies + Engagement)", 4),
    rep("Multi-Core — Query B2 (GROUP BY collection, split create/delete)", 4)
  ),
  impl = c(
    # Single-core B1
    "jq -s (C)",
    "aeson Typed FromJSON (Haskell)",
    "aeson Value KeyMap (Haskell)",
    "DuckDB auto-schema (C++)",
    "Python orjson",
    "Polars scan_ndjson + schema (Rust)",
    "Node.js V8 JSON.parse",
    "Rust serde_json (typed)",
    "talos-query (default GHC SIMD)",
    "talos-query (talos +c-simd)",

    # Single-core B2
    "aeson Typed FromJSON (Haskell)",
    "aeson Value KeyMap (Haskell)",
    "Python orjson",
    "DuckDB auto-schema (C++)",
    "Node.js V8 JSON.parse",
    "Polars scan_ndjson + schema (Rust)",
    "talos-query (default GHC SIMD)",
    "Rust sonic-rs SIMD (typed)",
    "talos-query (talos +c-simd)",

    # Multi-core B1
    "DuckDB explicit schema (C++)",
    "talos-query ndjsonPar (default GHC SIMD)",
    "Polars scan_ndjson + schema (Rust)",
    "talos-query ndjsonPar (talos +c-simd)",

    # Multi-core B2
    "DuckDB explicit schema (C++)",
    "talos-query ndjsonPar (default GHC SIMD)",
    "Polars scan_ndjson + schema (Rust)",
    "talos-query ndjsonPar (talos +c-simd)"
  ),
  mb_s = c(
    117.5, 243.8, 253.9, 462.6, 529.1, 559.1, 577.7, 1059.9, 1353.6, 2118.3,
    241.3, 247.2, 479.2, 509.5, 547.9, 683.1, 1119.9, 1156.0, 1534.8,
    2678.7, 4884.8, 4538.7, 7238.3,
    2895.9, 4070.5, 5768.7, 5663.7
  ),
  ms = c(
    241.7, 116.5, 111.9, 61.4, 53.7, 50.8, 49.2, 26.8, 21.0, 13.4,
    117.7, 114.9,  59.3, 55.8, 51.9, 41.6, 25.4, 24.6, 18.5,
     10.6,   5.8,   6.3,  3.9,
      9.8,   7.0,   4.9,  5.0
  ),
  group = c(
    "Other", "Haskell", "Haskell", "Other", "Other", "Other", "Other", "Rust", "TalosGHC", "TalosC",
    "Haskell", "Haskell", "Other", "Other", "Other", "Other", "TalosGHC", "Rust", "TalosC",
    "Other", "TalosGHC", "Other", "TalosC",
    "Other", "TalosGHC", "Other", "TalosC"
  ),
  stringsAsFactors = FALSE
)

df$label <- sprintf("%s MB/s  (%.1f ms)", format(round(df$mb_s), big.mark = ",", trim = TRUE), df$ms)

# Order bars by throughput within each facet via unique factor keys
df$panel <- factor(df$panel, levels = unique(df$panel))
df$row_key <- paste(df$panel, df$impl, sep = "___")
ord <- order(df$panel, df$mb_s)
df$row_key <- factor(df$row_key, levels = df$row_key[ord])

palette <- c(
  "TalosGHC" = "#059669",
  "TalosC"   = "#0D9488",
  "Haskell"  = "#94A3B8",
  "Other"    = "#3B82F6",
  "Rust"     = "#64748B"
)

p <- ggplot(df, aes(x = mb_s, y = row_key, fill = group)) +
  geom_col(width = 0.72) +
  geom_text(aes(label = label), hjust = -0.04, size = 2.85, color = "#1E293B", fontface = "bold") +
  facet_wrap(~ panel, ncol = 2, scales = "free") +
  scale_y_discrete(labels = function(x) sub("^.*___", "", x)) +
  scale_fill_manual(
    values = palette,
    name = NULL,
    breaks = c("TalosGHC", "TalosC", "Haskell", "Other", "Rust"),
    labels = c(
      "talos-query (default GHC SIMD)",
      "talos-query (optional talos +c-simd)",
      "aeson (Haskell)",
      "Query / Scripting Engines",
      "Rust Typed Baseline"
    )
  ) +
  scale_x_continuous(
    expand = expansion(mult = c(0, 0.36)),
    labels = function(x) format(x, big.mark = ",", trim = TRUE)
  ) +
  guides(fill = guide_legend(nrow = 2, byrow = TRUE)) +
  labs(
    title = "Bluesky Jetstream NDJSON Queries — Single-Core & Multi-Core Throughput",
    subtitle = "60,000 events (28.4 MB NDJSON) • Apple Silicon M5 Max (18 cores) • GHC 10.0.1-rc1 (-O2) • Exact oracle parity verified",
    x = "Throughput (MB/s, higher is better)",
    y = NULL
  ) +
  theme_minimal(base_size = 10.5) +
  theme(
    plot.background      = element_rect(fill = "#FFFFFF", color = NA),
    panel.background     = element_rect(fill = "#FFFFFF", color = NA),
    panel.grid.major.y   = element_blank(),
    panel.grid.minor     = element_blank(),
    panel.grid.major.x   = element_line(color = "#E2E8F0", linewidth = 0.4),
    strip.text           = element_text(face = "bold", size = 9.5, hjust = 0, color = "#0F172A"),
    strip.background     = element_rect(fill = "#F1F5F9", color = NA),
    plot.title           = element_text(face = "bold", size = 13.0, color = "#0F172A"),
    plot.subtitle        = element_text(size = 8.8, color = "#475569", margin = margin(b = 8)),
    axis.text.y          = element_text(color = "#1E293B", face = "bold", size = 8.6),
    axis.text.x          = element_text(color = "#475569", size = 8.5),
    legend.position      = "top",
    legend.justification = "left",
    legend.text          = element_text(size = 8.6, color = "#1E293B"),
    legend.key.size      = unit(0.40, "cm"),
    plot.margin          = margin(14, 18, 12, 12)
  )

ggsave(out_png, plot = p, width = 14.2, height = 8.2, dpi = 200, bg = "#FFFFFF")
cat("Wrote Bluesky NDJSON benchmark chart to:", out_png, "\n")

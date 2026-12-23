#!/usr/bin/env Rscript
# talos-query CSV benchmark comparison chart vs Polars 2.2 & Rust ByteRecord
# (320k rows x 30 cols = 62.9 MB CSV, Apple Silicon M5 Max, 18 cores).
# Usage: Rscript bench/plot_benchmarks.R [output_png]

suppressPackageStartupMessages({
  library(ggplot2)
})

args <- commandArgs(trailingOnly = TRUE)
out_png <- if (length(args) >= 1) args[1] else "docs/benchmarks.png"
dir.create(dirname(out_png), showWarnings = FALSE, recursive = TRUE)

df <- data.frame(
  panel = c(
    rep("Single-Core — Selective Pushdown (IEX & qty >= 8000)", 3),
    rep("Single-Core — GROUP BY + VWAP + Rate", 3),
    rep("Multi-Core — Selective Pushdown (IEX & qty >= 8000)", 3),
    rep("Multi-Core — GROUP BY + VWAP + Rate", 3)
  ),
  impl = c(
    "Rust ByteRecord (1 core)",
    "Polars 2.2 (Rust, 1 core)",
    "talos-query (1 core)",

    "Rust ByteRecord (1 core)",
    "Polars 2.2 (Rust, 1 core)",
    "talos-query (1 core)",

    "Rust ByteRecord (multi-core)",
    "Polars 2.2 (Rust, multi-core)",
    "talos-query csvPar (18 cores)",

    "Rust ByteRecord (multi-core)",
    "Polars 2.2 (Rust, multi-core)",
    "talos-query csvPar (18 cores)"
  ),
  mb_s = c(
    1511,  1858,  4094,
    1254,  1986,  3062,
    10951, 14748, 24081,
    8795,  9639,  22140
  ),
  ms = c(
    41.6, 33.9, 15.4,
    50.2, 31.7, 20.5,
     5.7,  4.3,  2.6,
     7.2,  6.5,  2.8
  ),
  group = c(
    "Rust", "Polars", "Talos",
    "Rust", "Polars", "Talos",
    "Rust", "Polars", "Talos",
    "Rust", "Polars", "Talos"
  ),
  stringsAsFactors = FALSE
)

df$label <- sprintf("%s MB/s  (%.1f ms)", format(round(df$mb_s), big.mark = ",", trim = TRUE), df$ms)

df$panel <- factor(df$panel, levels = unique(df$panel))
df$row_key <- paste(df$panel, df$impl, sep = "___")
ord <- order(df$panel, df$mb_s)
df$row_key <- factor(df$row_key, levels = df$row_key[ord])

palette <- c(
  "Talos"  = "#059669",
  "Polars" = "#3B82F6",
  "Rust"   = "#64748B"
)

p <- ggplot(df, aes(x = mb_s, y = row_key, fill = group)) +
  geom_col(width = 0.66) +
  geom_text(aes(label = label), hjust = -0.04, size = 3.0, color = "#1E293B", fontface = "bold") +
  facet_wrap(~ panel, ncol = 2, scales = "free") +
  scale_y_discrete(labels = function(x) sub("^.*___", "", x)) +
  scale_fill_manual(
    values = palette,
    name = NULL,
    breaks = c("Talos", "Polars", "Rust"),
    labels = c("talos-query (Haskell, GHC 10 SIMD)", "Polars 2.2 (Rust)", "Rust csv ByteRecord")
  ) +
  scale_x_continuous(
    expand = expansion(mult = c(0, 0.36)),
    labels = function(x) format(x, big.mark = ",", trim = TRUE)
  ) +
  labs(
    title = "Wide Trade CSV Queries — Single-Core & Multi-Core Throughput",
    subtitle = "320,000 rows × 30 cols (62.9 MB CSV) • Apple Silicon M5 Max (18 cores) • GHC 10.0.1-rc1 (-O2)",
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
    axis.text.y          = element_text(color = "#1E293B", face = "bold", size = 8.8),
    axis.text.x          = element_text(color = "#475569", size = 8.5),
    legend.position      = "top",
    legend.justification = "left",
    legend.text          = element_text(size = 8.8, color = "#1E293B", face = "bold"),
    legend.key.size      = unit(0.40, "cm"),
    plot.margin          = margin(14, 18, 12, 12)
  )

ggsave(out_png, plot = p, width = 13.6, height = 6.2, dpi = 200, bg = "#FFFFFF")
cat("Wrote talos-query CSV benchmark chart to:", out_png, "\n")

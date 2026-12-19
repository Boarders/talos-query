#!/usr/bin/env Rscript
# talos-query vs idiomatic cassava benchmark comparison chart (62.9 MB / 320k rows x 30 cols).
# Usage: Rscript bench/plot_benchmarks.R [output_png]

suppressPackageStartupMessages({
  library(ggplot2)
})

args <- commandArgs(trailingOnly = TRUE)
out_png <- if (length(args) >= 1) args[1] else "docs/benchmarks.png"
dir.create(dirname(out_png), showWarnings = FALSE, recursive = TRUE)

df <- data.frame(
  workload = c(
    "Selective Pushdown Query\n(IEX & qty >= 8000 -> count, sum, mean)",
    "Selective Pushdown Query\n(IEX & qty >= 8000 -> count, sum, mean)",
    "Selective Pushdown Query\n(IEX & qty >= 8000 -> count, sum, mean)",
    "GROUP BY exchange + VWAP + Hit Rate\n(qty >= 5000, price > 300)",
    "GROUP BY exchange + VWAP + Hit Rate\n(qty >= 5000, price > 300)",
    "GROUP BY exchange + VWAP + Hit Rate\n(qty >= 5000, price > 300)"
  ),
  impl = c(
    "cassava (Streaming decodeByName)",
    "talos-query (1 core, pure Haskell +simd)",
    "talos-query (multi-core -N, pure Haskell +simd)",
    "cassava (Streaming decodeByName)",
    "talos-query (1 core, pure Haskell +simd)",
    "talos-query (multi-core -N, pure Haskell +simd)"
  ),
  mb_s = c(
    65.5, 1584.7, 8759.4,
    56.5, 1110.2, 5513.0
  ),
  ms = c(
    960.4, 39.7, 7.2,
    1113.0, 56.7, 11.4
  ),
  stringsAsFactors = FALSE
)

ref <- df[df$impl == "cassava (Streaming decodeByName)", c("workload", "mb_s")]
names(ref)[2] <- "base_mb_s"
df <- merge(df, ref, by = "workload", sort = FALSE)
df$speedup <- df$mb_s / df$base_mb_s

df$label <- ifelse(
  df$impl == "cassava (Streaming decodeByName)",
  sprintf("%.1f MB/s  (%.0f ms, 1.0x)", df$mb_s, df$ms),
  sprintf("%s MB/s  (%.1f ms, %.1fx)",
          format(round(df$mb_s), big.mark = ",", trim = TRUE), df$ms, df$speedup)
)

wl_order <- rev(unique(df$workload))
df$workload <- factor(df$workload, levels = wl_order)
df$impl <- factor(
  df$impl,
  levels = c(
    "cassava (Streaming decodeByName)",
    "talos-query (1 core, pure Haskell +simd)",
    "talos-query (multi-core -N, pure Haskell +simd)"
  )
)

palette <- c(
  "cassava (Streaming decodeByName)"                = "#94A3B8",
  "talos-query (1 core, pure Haskell +simd)"        = "#2563EB",
  "talos-query (multi-core -N, pure Haskell +simd)" = "#059669"
)

p <- ggplot(df, aes(x = mb_s, y = workload, fill = impl)) +
  geom_col(position = position_dodge2(width = 0.82, reverse = TRUE, padding = 0.08), width = 0.74) +
  geom_text(
    aes(label = label),
    position = position_dodge2(width = 0.82, reverse = TRUE, padding = 0.08),
    hjust = -0.04,
    size = 3.1,
    color = "#1E293B",
    fontface = "bold"
  ) +
  scale_fill_manual(values = palette, name = NULL) +
  scale_x_continuous(
    expand = expansion(mult = c(0, 0.38)),
    labels = function(x) format(x, big.mark = ",", trim = TRUE)
  ) +
  guides(fill = guide_legend(nrow = 2, byrow = TRUE)) +
  labs(
    title = "talos-query vs Idiomatic cassava — Vectorized Bitmask Streaming Queries",
    subtitle = "320,000 rows x 30 cols (62.9 MB CSV) • Apple Silicon M5 Max • GHC 10.0.1-rc1 (-O2, 100% pure Haskell, zero FFI)",
    x = "Query Throughput (MB/s, higher is better)",
    y = NULL
  ) +
  theme_minimal(base_size = 11) +
  theme(
    plot.background      = element_rect(fill = "#FFFFFF", color = NA),
    panel.background     = element_rect(fill = "#FFFFFF", color = NA),
    panel.grid.major.y   = element_blank(),
    panel.grid.minor     = element_blank(),
    panel.grid.major.x   = element_line(color = "#E2E8F0", linewidth = 0.4),
    plot.title           = element_text(face = "bold", size = 13.0, color = "#0F172A"),
    plot.subtitle        = element_text(size = 8.9, color = "#475569", margin = margin(b = 8)),
    axis.text.y          = element_text(color = "#1E293B", face = "bold", size = 9.5),
    axis.text.x          = element_text(color = "#475569"),
    legend.position      = "top",
    legend.justification = "left",
    legend.text          = element_text(size = 9.0, color = "#1E293B", face = "bold"),
    legend.key.size      = unit(0.45, "cm"),
    plot.margin          = margin(14, 22, 12, 12)
  )

ggsave(out_png, plot = p, width = 11.4, height = 5.4, dpi = 200, bg = "#FFFFFF")
cat("Wrote talos-query benchmark chart to:", out_png, "\n")

# HIPPS replication figures (Windows / RStudio)
# Save this file inside: n3c_pregnancy_cohort-main/replication/
# Input: replication/outputs/step7_final_pregnancy_episodes.csv
# Optional: step3_HIP_episodes.csv, step5_PPS_episodes.csv,
#           step6_merged_episodes.csv, ../Matcho_term_durations.xlsx
# Output: replication/outputs/figures/ (six PNG + six PDF)
# Does not connect to PostgreSQL; never modifies input files.

packages <- c("ggplot2", "dplyr", "readr", "scales", "readxl")
missing_pkgs <- packages[!vapply(packages, requireNamespace, logical(1), quietly = TRUE)]
if (length(missing_pkgs)) {
  message("Installing missing R packages: ", paste(missing_pkgs, collapse = ", "))
  install.packages(missing_pkgs, repos = "https://cloud.r-project.org")
}
suppressPackageStartupMessages({
  library(ggplot2); library(dplyr); library(readr)
  library(scales); library(readxl)
})

# If running from RStudio, set Working Directory to the replication folder.
# Rscript command-line mode also works from the replication folder.
base_dir <- getwd()
if (!file.exists(file.path(base_dir, "outputs", "step7_final_pregnancy_episodes.csv"))) {
  stop("Cannot find outputs/step7_final_pregnancy_episodes.csv. Set RStudio working directory to the replication folder first. Current working directory: ", base_dir)
}
out_dir <- file.path(base_dir, "outputs")
fig_dir <- file.path(out_dir, "figures")
dir.create(fig_dir, recursive = TRUE, showWarnings = FALSE)

raw <- read_csv(file.path(out_dir, "step7_final_pregnancy_episodes.csv"), show_col_types = FALSE)
needed <- c("person_id", "episode_number", "HIP_flag", "PPS_flag", "final_outcome_category",
            "precision_category", "inferred_episode_start", "inferred_episode_end",
            "gestational_age_days_calculated")
stopifnot(all(needed %in% names(raw)))

cases <- raw %>% mutate(
  HIP_flag = as.integer(HIP_flag), PPS_flag = as.integer(PPS_flag),
  final_outcome_category = as.character(final_outcome_category),
  precision_category = as.character(precision_category),
  inferred_episode_start = as.Date(inferred_episode_start),
  inferred_episode_end = as.Date(inferred_episode_end),
  gestational_age_days_calculated = as.numeric(gestational_age_days_calculated),
  source = case_when(
    HIP_flag == 1L & PPS_flag == 0L ~ "HIP only",
    HIP_flag == 1L & PPS_flag == 1L ~ "Both HIP & PPS",
    HIP_flag == 0L & PPS_flag == 1L ~ "PPS only",
    TRUE ~ "Neither / invalid"),
  outcome_status = case_when(
    is.na(final_outcome_category) | final_outcome_category == "" ~ "Missing outcome",
    final_outcome_category == "PREG" ~ "PREG (unspecified)",
    TRUE ~ "Specific outcome")
)

# Counts for HIP/PPS originals: read their local episode CSV if present; otherwise
# use figures printed by the successful pipeline runs (recorded in this script).
count_csv_or_log <- function(filename, log_value) {
  p <- file.path(out_dir, filename)
  if (file.exists(p)) nrow(read_csv(p, show_col_types = FALSE)) else log_value
}
n_hip <- count_csv_or_log("step3_HIP_episodes.csv", 788L)
n_pps <- count_csv_or_log("step5_PPS_episodes.csv", 2074L)
n_final <- nrow(cases)
if (any(cases$source == "Neither / invalid", na.rm = TRUE)) warning("Unexpected HIP/PPS flags found")

# Chart styling: English labels to avoid font issues across Windows installations.
# For Chinese labels, set a local Windows font such as Microsoft YaHei.
navy <- "#16324f"; teal <- "#12867d"; blue <- "#4e8fb6"
gold <- "#db9b45"; gray <- "#8794a6"; red <- "#c45d54"
base_theme <- theme_minimal(base_size = 13) + theme(
  plot.title = element_text(face = "bold", size = 17, color = navy),
  plot.subtitle = element_text(size = 10.5, color = "#586b7d"),
  plot.caption = element_text(size = 9, color = "#657589", hjust = 0),
  panel.grid.minor = element_blank(),
  panel.grid.major.y = element_blank(),
  axis.title = element_text(color = navy),
  plot.margin = margin(15, 22, 15, 15)
)
scale_y_counts <- function() scale_y_continuous(labels = comma, expand = expansion(mult = c(0, .12)))

save_both <- function(plot, filename, width = 10, height = 6.1) {
  png_path <- file.path(fig_dir, paste0(filename, ".png"))
  pdf_path <- file.path(fig_dir, paste0(filename, ".pdf"))
  ggsave(png_path, plot = plot, width = width, height = height, dpi = 300, bg = "white", limitsize = FALSE)
  tryCatch(
    ggsave(pdf_path, plot = plot, width = width, height = height,
           device = grDevices::cairo_pdf, bg = "white", limitsize = FALSE),
    error = function(e) {
      warning("Cairo PDF not available; using default PDF device for ", filename, ": ", conditionMessage(e))
      ggsave(pdf_path, plot = plot, width = width, height = height, device = "pdf", bg = "white", limitsize = FALSE)
    }
  )
  message("Saved: ", png_path, " + PDF")
}

# 1. Seven-step workflow with grounded local run totals.
flow_data <- data.frame(
  step = seq_len(7),
  label = c("1  Concept mapping", "2  Specificity", "3  HIP episodes",
            "4  Gestational timing", "5  PPS episodes", "6  HIP + PPS merge", "7  ESD + metadata"),
  result = c("249 standard concepts", "13 frequent; 0 highly specific",
             paste0(comma(n_hip), " HIP events"), "28 timing candidates",
             paste0(comma(n_pps), " PPS events"), paste0(comma(n_final), " merged"),
             paste0(comma(n_final), " final")),
  x = 1, y = 7:1
)
p1 <- ggplot(flow_data) +
  geom_tile(aes(x = x, y = y), width = 1.66, height = .83, fill = "#e7f0f5", color = "white", linewidth = 1) +
  geom_text(aes(x = x-.73, y = y+.17, label = label), hjust = 0, fontface = "bold", size = 4.3, color = navy) +
  geom_text(aes(x = x-.73, y = y-.16, label = result), hjust = 0, size = 3.7, color = teal) +
  annotate("text", x = 2.0, y = 4, label = "Steps 4-5 used\nauthor-supplied\nreference concepts", size = 3.5, color = "#7b5830", hjust = 0) +
  coord_cartesian(xlim = c(.1, 3.2), ylim = c(.4, 7.6), clip = "off") +
  labs(title = "HIPPS replication: seven steps completed", subtitle = "Counts from successful local runs; Step 4 used the authors' reference concept list", caption = "Workflow summary, not a patient-level attrition funnel") +
  theme_void(base_size = 13) + theme(plot.title = element_text(face = "bold", size = 17, color = navy), plot.subtitle = element_text(color = gray), plot.caption = element_text(hjust = 0, color = gray))
save_both(p1, "01_seven_step_workflow", 11, 7.8)

# 2. Algorithm episode totals (not additive after merging).
sizes <- tibble(stage = factor(c("HIP", "PPS", "Merged"), levels = c("HIP", "PPS", "Merged")),
                count = c(n_hip, n_pps, n_final))
p2 <- ggplot(sizes, aes(stage, count, fill = stage)) +
  geom_col(width = .59) + geom_text(aes(label = comma(count)), vjust = -.5, fontface = "bold", size = 5) +
  scale_fill_manual(values = c(HIP = blue, PPS = teal, Merged = navy), guide = "none") +
  scale_y_counts() + labs(title = "HIP, PPS, and final merged episodes", x = NULL, y = "Episode records",
       caption = "The merged result removes cross-algorithm overlap; these are not consecutive funnel stages.") + base_theme
save_both(p2, "02_episode_counts")

# 3. Sources of merged episodes.
source_order <- c("PPS only", "Both HIP & PPS", "HIP only")
source_df <- cases %>% count(source, name = "n") %>%
  mutate(source = factor(source, levels = source_order), pct = n / n_final)
p3 <- ggplot(source_df, aes(source, n, fill = source)) +
  geom_col(width = .65) +
  geom_text(aes(label = paste0(comma(n), "  (", percent(pct, accuracy = .1), ")")),
            vjust = -.5, fontface = "bold", size = 4.1) +
  scale_fill_manual(values = c("PPS only" = teal, "Both HIP & PPS" = blue, "HIP only" = gold), guide = "none") +
  scale_y_counts() + labs(title = "Where the merged episodes come from", x = NULL, y = "Episode records",
       caption = "Both means both algorithms identified an overlapping pregnancy episode, not independent clinical validation.") + base_theme
save_both(p3, "03_algorithm_contribution")

# 4. Outcome completeness: important distinction between PREG and a specific outcome.
out_order <- c("Missing outcome", "PREG (unspecified)", "Specific outcome")
out_df <- cases %>% count(outcome_status, name = "n") %>%
  mutate(outcome_status = factor(outcome_status, levels = out_order), pct = n / n_final)
p4 <- ggplot(out_df, aes(outcome_status, n, fill = outcome_status)) +
  geom_col(width = .65) +
  geom_text(aes(label = paste0(comma(n), "  (", percent(pct, accuracy = .1), ")")),
            vjust = -.5, fontface = "bold", size = 4.1) +
  scale_fill_manual(values = c("Missing outcome" = gray, "PREG (unspecified)" = gold, "Specific outcome" = teal), guide = "none") +
  scale_y_counts() + labs(title = "Outcome completeness of final episodes", x = NULL, y = "Episode records",
       caption = "PREG marks an unspecified outcome; it is not evidence of a confirmed end of pregnancy.") + base_theme
save_both(p4, "04_outcome_completeness")

# 5. Start date precision categories: show original algorithm labels.
precision_df <- cases %>% count(precision_category, name = "n") %>%
  arrange(n) %>% mutate(precision_category = factor(precision_category, levels = precision_category))
p5 <- ggplot(precision_df, aes(precision_category, n, fill = precision_category)) +
  geom_col(width = .72) + geom_text(aes(label = comma(n)), hjust = -.15, size = 4) +
  coord_flip() +
  scale_fill_manual(values = setNames(ifelse(as.character(precision_df$precision_category) %in%
                                        c("non-specific", "three-month", "week_poor-support"), gold, teal),
                                     as.character(precision_df$precision_category)), guide = "none") +
  scale_y_continuous(labels = comma, expand = expansion(mult = c(0, .14))) +
  labs(title = "Estimated start date precision", x = NULL, y = "Episode records",
       caption = "Precision is an algorithm-assigned category; it is not measured against true pregnancy start dates.") + base_theme
save_both(p5, "05_start_date_precision", 11, 6.4)

# 6. Pregnancy duration versus the author's outcome-specific term limits.
# Show only episodes with a SPECIFIC outcome and both inferred dates available.
specific <- c("LB", "SB", "DELIV", "ECT", "AB", "SA")
duration_df <- cases %>% filter(final_outcome_category %in% specific,
                                !is.na(inferred_episode_start), !is.na(inferred_episode_end)) %>%
  mutate(duration_days = as.numeric(inferred_episode_end - inferred_episode_start))
limits_path <- file.path(dirname(base_dir), "Matcho_term_durations.xlsx")
if (file.exists(limits_path)) {
  limits <- read_excel(limits_path) %>%
    select(category, min_term, max_term) %>%
    mutate(category = as.character(category), min_term = as.numeric(min_term), max_term = as.numeric(max_term))
} else {
  warning("Matcho_term_durations.xlsx not found; displaying known reference limits from the author's workbook")
  limits <- tibble(category = c("LB", "SB", "DELIV", "ECT", "AB", "SA"),
                   min_term = c(161, 140, 140, 42, 42, 28),
                   max_term = c(301, 301, 301, 84, 168, 139))
}
duration_df <- duration_df %>% left_join(limits, by = c("final_outcome_category" = "category")) %>%
  mutate(outside = !is.na(min_term) & (duration_days < min_term | duration_days > max_term))
limits <- limits %>% filter(category %in% unique(duration_df$final_outcome_category))
category_order <- c("LB", "AB", "SA", "DELIV", "ECT", "SB")
duration_df <- duration_df %>% mutate(category = factor(final_outcome_category, levels = category_order))
limits <- limits %>% mutate(category = factor(category, levels = category_order))
p6 <- ggplot() +
  geom_segment(data = limits, aes(x = min_term, xend = max_term, y = category, yend = category),
               linewidth = 8, color = "#cbe5df", lineend = "round") +
  geom_jitter(data = duration_df, aes(x = duration_days, y = category, color = outside),
              height = .20, width = 0, alpha = .85, size = 2.6) +
  scale_color_manual(values = c(`FALSE` = navy, `TRUE` = red),
                     labels = c(`FALSE` = "Inside expected range", `TRUE` = "Outside expected range"), name = NULL) +
  scale_x_continuous(breaks = seq(0, 350, by = 50), limits = c(0, 355)) +
  labs(title = "Pregnancy durations vs author-defined limits", subtitle = "Each dot = an episode with specific outcome and both inferred dates",
       x = "Inferred pregnancy duration (days)", y = "Final outcome", caption = "Pale bars show the author's expected ranges. Outliers require clinical review, not automatic deletion.") +
  base_theme + theme(legend.position = "bottom", panel.grid.major.y = element_blank())
save_both(p6, "06_duration_validation", 11, 6.2)

# Reproducible quality summary, useful for slide notes.
qc <- tibble(
  metric = c("final_episode_rows", "distinct_people", "missing_inferred_start",
             "missing_inferred_end", "specific_outcome_rows", "unspecified_PREG_rows",
             "missing_outcome_rows", "negative_date_durations", "out_of_author_term_range_specific_outcomes"),
  value = c(n_final, n_distinct(cases$person_id), sum(is.na(cases$inferred_episode_start)),
            sum(is.na(cases$inferred_episode_end)), sum(cases$outcome_status == "Specific outcome"),
            sum(cases$outcome_status == "PREG (unspecified)"),
            sum(cases$outcome_status == "Missing outcome"),
            sum(cases$inferred_episode_end < cases$inferred_episode_start, na.rm = TRUE),
            sum(duration_df$outside, na.rm = TRUE))
)
write_csv(qc, file.path(fig_dir, "quality_summary_for_slides.csv"))
cat("\nALL DONE. Figures in:\n", normalizePath(fig_dir, winslash = "/"), "\n", sep = "")
print(qc)

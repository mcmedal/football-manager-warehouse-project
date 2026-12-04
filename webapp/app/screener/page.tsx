'use client';

import React, { useState, useEffect, useRef, Suspense } from 'react';
import Link from 'next/link';
import { useSearchParams } from 'next/navigation';
import {
  Search,
  Filter,
  Plus,
  X,
  ChevronDown,
  RotateCcw,
  Download,
  Table as TableIcon,
  Sparkles,
  ArrowUpDown,
  ArrowUp,
  ArrowDown,
  Shield,
  Award,
  Star,
} from 'lucide-react';
import { ScreenerFilter } from '@/app/api/screener/route';
import { useShortlist } from '@/lib/shortlist';

interface PlayerRow {
  player_key: number;
  player_id?: number;
  player_name: string;
  age: number;
  position: string;
  club_name: string;
  league: string;
  league_difficulty_coef: number;
  is_own_squad: number;
  contracted?: string;
  minutes_played: number;
  wage_per_week_k: number;
  transfer_value_m: number;
  data_freshness?: 'Fresh' | 'Stale' | 'New';
  is_stats_stale?: number | boolean;
  // Outfield Core & Advanced Metrics
  goals_per90?: number;
  assists_per90?: number;
  xGoals_per90?: number;
  non_penalty_xGoals_per90?: number;
  xAssits_per90?: number;
  xAssists_per90?: number;
  npxg_plus_xa_per90?: number;
  goals_minus_xg_per90?: number;
  finishing_overperf_shrunk?: number;
  assist_luck?: number;
  assist_luck_shrunk?: number;
  goal_threat_share?: number;
  chance_creation_per_pass_pct?: number;
  xa_per_op_kp?: number;
  assists_per_op_kp?: number;
  npxg_per_shot?: number;
  box_presence_proxy?: number;
  long_range_goal_share?: number;
  shots_outside_box_ratio?: number;
  shots_per90?: number;
  xGoals_per_shot?: number;
  shot_on_target_rate?: number;
  conversion_rate?: number;
  chances_created_per90?: number;
  passes_attempted_per90?: number;
  pass_accuracy?: number;
  completed_passes_per90?: number;
  progressive_passes_per90?: number;
  progressive_actions_per90?: number;
  prog_rate_per_pass?: number;
  progressive_share_of_actions?: number;
  open_play_key_passes_per90?: number;
  crosses_attempted_per90?: number;
  cross_accuracy?: number;
  completed_crosses_per90?: number;
  open_play_crosses_attempted_per90?: number;
  open_play_cross_accuracy?: number;
  open_play_completed_crosses_per90?: number;
  crosses_share_of_creation?: number;
  dribbles_made_per90?: number;
  turnover_rate?: number;
  net_ball_security?: number;
  possession_won_per90?: number;
  possession_lost_per90?: number;
  possession_differential?: number;
  defensive_actions_per90?: number;
  non_clearance_def_actions_per90?: number;
  reactive_vs_positional?: number;
  tackles_attempted_per90?: number;
  tackle_accuracy?: number;
  key_tackles_per90?: number;
  interceptions_per90?: number;
  clearances_per90?: number;
  blocks_per90?: number;
  shots_blocked_per90?: number;
  duels_won_per90?: number;
  foul_per_duel?: number;
  foul_per_tackle?: number;
  clearance_per_aerial?: number;
  mistakes_leading_to_goals_per90?: number;
  cards_per_foul?: number;
  pressures_attempted_per90?: number;
  pressures_completed_per90?: number;
  pressure_efficiency?: number;
  pressure_accuracy?: number;
  headers_attempted_per90?: number;
  aerial_duels_won_per90?: number;
  heading_accuracy?: number;
  key_headers_per90?: number;
  sprints_per90?: number;
  distance_covered_km_per90?: number;
  sprints_per_km?: number;
  high_press_load?: number;
  fouls_made_per90?: number;
  fouls_against_per90?: number;
  fouls_won_net?: number;
  yellow_cards_per90?: number;
  red_cards_per90?: number;
  discipline_index?: number;
  cost_per_xgi?: number;
  xgi_per_cost_m?: number;
  goals_per90_adj?: number;
  xGoals_per90_adj?: number;
  non_penalty_xGoals_per90_adj?: number;
  xAssists_per90_adj?: number;
  npxg_plus_xa_per90_adj?: number;
  on_pitch_goal_diff_per90?: number;
  on_pitch_gd_shrunk?: number;
  // Goalkeeper
  shots_faced_per90?: number;
  shots_faced_total?: number;
  xgot_faced_per90?: number;
  shot_difficulty?: number;
  xgp_per_shot?: number;
  xgp_per_shot_shrunk?: number;
  goals_vs_xgot_ratio?: number;
  xgp_per_season?: number;
  xgp_per_season_shrunk?: number;
  shot_stopping_delta?: number;
  shot_stopping_delta_shrunk?: number;
  xGoals_prevented_per90?: number;
  saves_made_per90?: number;
  saves_percentage?: number;
  xSave_rate?: number;
  goals_conceded_per90?: number;
  parry_rate?: number;
  tip_rate?: number;
  hold_rate?: number;
  hold_rate_shrunk?: number;
  hold_rate_over_expected?: number;
  hold_rate_pct?: number;
  saves_held_per90?: number;
  saves_tipped_per90?: number;
  saves_parried_per90?: number;
  sweeper_actions_per90?: number;
  sweeper_share?: number;
  sweeper_index?: number;
  giveaways_per90?: number;
  passing_involvement?: number;
  distribution_value?: number;
  penalties_faced_per90?: number;
  penalties_save_percentage?: number;
  pen_save_shrunk?: number;
  errors_leading_to_goal_per90?: number;
  errors_leading_to_goal_shrunk?: number;
  error_rate?: number;
  is_eligible?: number;
  sample_reliability?: number;
  value_gap?: number;
}

// Outfield Metric Catalog - comprehensive, deduplicated catalog of gold.mart_outfield_scouting_summary
const OUTFIELD_CATALOG = [
  // General & Competition
  { field: 'age', label: 'Age', category: 'General', defaultOp: '<=', defaultVal: 23, unit: 'yrs' },
  { field: 'minutes_played', label: 'Minutes Played', category: 'General', defaultOp: '>=', defaultVal: 900, unit: 'mins' },
  { field: 'is_own_squad', label: 'Own Squad Flag (1 = Squad, 0 = Target)', category: 'General', defaultOp: '=', defaultVal: 0, unit: '' },
  { field: 'contracted', label: 'Contracted / Expiry', category: 'General', defaultOp: 'like', defaultVal: '2026', unit: '' },
  { field: 'league', label: 'League Name', category: 'Competition', defaultOp: 'like', defaultVal: 'LIGA MX', unit: '' },
  { field: 'data_freshness', label: 'Data Freshness (Fresh / Stale / New)', category: 'General', defaultOp: '=', defaultVal: 'Fresh', unit: '' },
  { field: 'is_stats_stale', label: 'Stale Stats Flag (1 = Unchanged)', category: 'General', defaultOp: '=', defaultVal: 0, unit: '' },
  { field: 'league_difficulty_coef', label: 'League Difficulty Coef', category: 'Competition', defaultOp: '>=', defaultVal: 0.70, unit: 'x' },

  // Financials & Valuation
  { field: 'transfer_value_m', label: 'Transfer Value', category: 'Financials', defaultOp: '<=', defaultVal: 15, unit: '£M' },
  { field: 'wage_per_week_k', label: 'Wage Per Week', category: 'Financials', defaultOp: '<=', defaultVal: 20, unit: '£k' },
  { field: 'cost_per_xgi', label: 'Cost per xGI (Moneyball)', category: 'Financials', defaultOp: '<=', defaultVal: 20000, unit: '£' },
  { field: 'xgi_per_cost_m', label: 'xGI Output per £M (Moneyball)', category: 'Financials', defaultOp: '>=', defaultVal: 50.0, unit: '/£M' },
  { field: 'value_gap', label: 'Value Gap Index (Moneyball Gap)', category: 'Financials', defaultOp: '>=', defaultVal: 40.0, unit: '' },

  // Attacking
  { field: 'goals_per90', label: 'Goals / 90', category: 'Attacking', defaultOp: '>=', defaultVal: 0.30, unit: '/90' },
  { field: 'npxg_plus_xa_per90', label: 'NP-xG + xA / 90', category: 'Attacking', defaultOp: '>=', defaultVal: 0.45, unit: '/90' },
  { field: 'non_penalty_xGoals_per90', label: 'Non-Penalty xG / 90', category: 'Attacking', defaultOp: '>=', defaultVal: 0.35, unit: '/90' },
  { field: 'xGoals_per90', label: 'Expected Goals (xG) / 90', category: 'Attacking', defaultOp: '>=', defaultVal: 0.35, unit: '/90' },
  { field: 'goals_minus_xg_per90', label: 'Goals - xG (Shrunk Delta)', category: 'Attacking', defaultOp: '>=', defaultVal: 0.05, unit: '/90' },
  { field: 'goal_threat_share', label: 'Goal Threat Share (NPxG / NPxGI)', category: 'Attacking', defaultOp: '>=', defaultVal: 0.65, unit: '' },
  { field: 'shots_per90', label: 'Shots / 90', category: 'Attacking', defaultOp: '>=', defaultVal: 2.0, unit: '/90' },
  { field: 'xGoals_per_shot', label: 'xG per Shot (Incl. Pen)', category: 'Attacking', defaultOp: '>=', defaultVal: 0.12, unit: '' },
  { field: 'npxg_per_shot', label: 'NP-xG per Shot', category: 'Attacking', defaultOp: '>=', defaultVal: 0.12, unit: '' },
  { field: 'box_presence_proxy', label: 'Box Presence Proxy (Shots x xG/Shot)', category: 'Attacking', defaultOp: '>=', defaultVal: 0.30, unit: '' },
  { field: 'shot_on_target_rate', label: 'Shot on Target %', category: 'Attacking', defaultOp: '>=', defaultVal: 0.40, unit: '%' },
  { field: 'conversion_rate', label: 'Conversion Rate %', category: 'Attacking', defaultOp: '>=', defaultVal: 0.15, unit: '%' },
  { field: 'shots_outside_box_ratio', label: 'Shots Outside Box Ratio', category: 'Attacking', defaultOp: '<=', defaultVal: 0.35, unit: '' },
  { field: 'long_range_goal_share', label: 'Long Range Goal Share %', category: 'Attacking', defaultOp: '>=', defaultVal: 0.20, unit: '%' },

  // Creation & Passing
  { field: 'assists_per90', label: 'Assists / 90', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 0.20, unit: '/90' },
  { field: 'xAssists_per90', label: 'Expected Assists (xA) / 90', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 0.20, unit: '/90' },
  { field: 'assist_luck_shrunk', label: 'Assist Luck (Shrunk A - xA)', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 0.05, unit: '/90' },
  { field: 'chances_created_per90', label: 'Chances Created / 90', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 1.5, unit: '/90' },
  { field: 'open_play_key_passes_per90', label: 'Open-Play Key Passes / 90', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 0.8, unit: '/90' },
  { field: 'chance_creation_per_pass_pct', label: 'Chance Creation per Pass %', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 3.5, unit: '%' },
  { field: 'xa_per_op_kp', label: 'xA per Open-Play Key Pass', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 0.15, unit: '' },
  { field: 'assists_per_op_kp', label: 'Assists per Open-Play Key Pass', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 0.15, unit: '' },
  { field: 'progressive_passes_per90', label: 'Prog. Passes / 90', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 3.5, unit: '/90' },
  { field: 'progressive_actions_per90', label: 'Prog. Actions (Pass+Drib) / 90', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 5.0, unit: '/90' },
  { field: 'prog_rate_per_pass', label: 'Progressive Pass Rate %', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 10.0, unit: '%' },
  { field: 'progressive_share_of_actions', label: 'Progressive Share of Actions', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 0.12, unit: '' },
  { field: 'completed_passes_per90', label: 'Completed Passes / 90', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 35.0, unit: '/90' },
  { field: 'passes_attempted_per90', label: 'Passes Attempted / 90', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 40.0, unit: '/90' },
  { field: 'pass_accuracy', label: 'Pass Accuracy %', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 0.82, unit: '%' },
  { field: 'dribbles_made_per90', label: 'Dribbles Made / 90', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 1.5, unit: '/90' },
  { field: 'net_ball_security', label: 'Net Ball Security / 90', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 20.0, unit: '/90' },
  { field: 'turnover_rate', label: 'Turnover Rate', category: 'Creation & Passing', defaultOp: '<=', defaultVal: 0.35, unit: '' },
  { field: 'possession_won_per90', label: 'Possession Won / 90', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 4.5, unit: '/90' },
  { field: 'possession_lost_per90', label: 'Possession Lost / 90', category: 'Creation & Passing', defaultOp: '<=', defaultVal: 10.0, unit: '/90' },
  { field: 'possession_differential', label: 'Possession Differential / 90', category: 'Creation & Passing', defaultOp: '>=', defaultVal: 0.0, unit: '/90' },

  // Crossing
  { field: 'crosses_attempted_per90', label: 'Crosses Attempted / 90', category: 'Crossing', defaultOp: '>=', defaultVal: 3.0, unit: '/90' },
  { field: 'cross_accuracy', label: 'Cross Accuracy %', category: 'Crossing', defaultOp: '>=', defaultVal: 0.25, unit: '%' },
  { field: 'completed_crosses_per90', label: 'Completed Crosses / 90', category: 'Crossing', defaultOp: '>=', defaultVal: 0.5, unit: '/90' },
  { field: 'open_play_crosses_attempted_per90', label: 'OP Crosses Attempted / 90', category: 'Crossing', defaultOp: '>=', defaultVal: 2.0, unit: '/90' },
  { field: 'open_play_cross_accuracy', label: 'OP Cross Accuracy %', category: 'Crossing', defaultOp: '>=', defaultVal: 0.25, unit: '%' },
  { field: 'open_play_completed_crosses_per90', label: 'OP Completed Crosses / 90', category: 'Crossing', defaultOp: '>=', defaultVal: 0.4, unit: '/90' },
  { field: 'crosses_share_of_creation', label: 'Cross Share of Creation', category: 'Crossing', defaultOp: '>=', defaultVal: 0.30, unit: '' },

  // Defending
  { field: 'defensive_actions_per90', label: 'Defensive Actions / 90', category: 'Defending', defaultOp: '>=', defaultVal: 3.5, unit: '/90' },
  { field: 'non_clearance_def_actions_per90', label: 'Non-Clearance Def Act / 90', category: 'Defending', defaultOp: '>=', defaultVal: 3.0, unit: '/90' },
  { field: 'reactive_vs_positional', label: 'Reactive vs Positional Ratio', category: 'Defending', defaultOp: '>=', defaultVal: 0.45, unit: '' },
  { field: 'duels_won_per90', label: 'Duels Won / 90 (Ground+Air)', category: 'Defending', defaultOp: '>=', defaultVal: 4.0, unit: '/90' },
  { field: 'tackles_attempted_per90', label: 'Tackles Attempted / 90', category: 'Defending', defaultOp: '>=', defaultVal: 2.0, unit: '/90' },
  { field: 'tackle_accuracy', label: 'Tackle Accuracy %', category: 'Defending', defaultOp: '>=', defaultVal: 0.70, unit: '%' },
  { field: 'key_tackles_per90', label: 'Key Tackles / 90', category: 'Defending', defaultOp: '>=', defaultVal: 0.25, unit: '/90' },
  { field: 'interceptions_per90', label: 'Interceptions / 90', category: 'Defending', defaultOp: '>=', defaultVal: 1.2, unit: '/90' },
  { field: 'clearances_per90', label: 'Clearances / 90', category: 'Defending', defaultOp: '>=', defaultVal: 2.0, unit: '/90' },
  { field: 'blocks_per90', label: 'Blocks / 90', category: 'Defending', defaultOp: '>=', defaultVal: 0.8, unit: '/90' },
  { field: 'shots_blocked_per90', label: 'Shots Blocked / 90', category: 'Defending', defaultOp: '>=', defaultVal: 0.5, unit: '/90' },
  { field: 'clearance_per_aerial', label: 'Clearances per Aerial Ratio', category: 'Defending', defaultOp: '>=', defaultVal: 0.5, unit: '' },
  { field: 'mistakes_leading_to_goals_per90', label: 'Mistakes Leading to Goals / 90', category: 'Defending', defaultOp: '<=', defaultVal: 0.05, unit: '/90' },

  // Pressing & Discipline
  { field: 'pressures_attempted_per90', label: 'Pressures Attempted / 90', category: 'Pressing & Discipline', defaultOp: '>=', defaultVal: 12.0, unit: '/90' },
  { field: 'pressures_completed_per90', label: 'Pressures Completed / 90', category: 'Pressing & Discipline', defaultOp: '>=', defaultVal: 3.5, unit: '/90' },
  { field: 'pressure_accuracy', label: 'Press Success %', category: 'Pressing & Discipline', defaultOp: '>=', defaultVal: 25.0, unit: '%' },
  { field: 'high_press_load', label: 'High Press Load Index', category: 'Pressing & Discipline', defaultOp: '>=', defaultVal: 8.0, unit: '' },
  { field: 'fouls_made_per90', label: 'Fouls Committed / 90', category: 'Pressing & Discipline', defaultOp: '<=', defaultVal: 1.5, unit: '/90' },
  { field: 'fouls_against_per90', label: 'Fouls Drawn / 90', category: 'Pressing & Discipline', defaultOp: '>=', defaultVal: 1.5, unit: '/90' },
  { field: 'fouls_won_net', label: 'Net Fouls Drawn / 90', category: 'Pressing & Discipline', defaultOp: '>=', defaultVal: 0.5, unit: '/90' },
  { field: 'yellow_cards_per90', label: 'Yellow Cards / 90', category: 'Pressing & Discipline', defaultOp: '<=', defaultVal: 0.25, unit: '/90' },
  { field: 'red_cards_per90', label: 'Red Cards / 90', category: 'Pressing & Discipline', defaultOp: '<=', defaultVal: 0.02, unit: '/90' },
  { field: 'discipline_index', label: 'Discipline Penalty Index', category: 'Pressing & Discipline', defaultOp: '<=', defaultVal: 2.0, unit: '' },
  { field: 'cards_per_foul', label: 'Cards per Foul Ratio', category: 'Pressing & Discipline', defaultOp: '<=', defaultVal: 0.15, unit: '' },
  { field: 'foul_per_duel', label: 'Fouls per Duel Ratio', category: 'Pressing & Discipline', defaultOp: '<=', defaultVal: 0.25, unit: '' },
  { field: 'foul_per_tackle', label: 'Fouls per Tackle Ratio', category: 'Pressing & Discipline', defaultOp: '<=', defaultVal: 0.80, unit: '' },

  // Physical & Aerial
  { field: 'headers_attempted_per90', label: 'Headers Attempted / 90', category: 'Physical & Aerial', defaultOp: '>=', defaultVal: 4.0, unit: '/90' },
  { field: 'aerial_duels_won_per90', label: 'Aerial Duels Won / 90', category: 'Physical & Aerial', defaultOp: '>=', defaultVal: 2.5, unit: '/90' },
  { field: 'heading_accuracy', label: 'Heading Accuracy %', category: 'Physical & Aerial', defaultOp: '>=', defaultVal: 0.50, unit: '%' },
  { field: 'key_headers_per90', label: 'Key Headers / 90', category: 'Physical & Aerial', defaultOp: '>=', defaultVal: 0.50, unit: '/90' },
  { field: 'sprints_per_km', label: 'Sprints per km (Intensity)', category: 'Physical & Aerial', defaultOp: '>=', defaultVal: 0.60, unit: '/km' },
  { field: 'sprints_per90', label: 'Sprints / 90', category: 'Physical & Aerial', defaultOp: '>=', defaultVal: 15.0, unit: '/90' },
  { field: 'distance_covered_km_per90', label: 'Distance Covered / 90', category: 'Physical & Aerial', defaultOp: '>=', defaultVal: 11.0, unit: 'km' },

  // League-Adjusted & Context
  { field: 'goals_per90_adj', label: 'League-Adj Goals / 90', category: 'League-Adj & Context', defaultOp: '>=', defaultVal: 0.25, unit: '/90' },
  { field: 'xGoals_per90_adj', label: 'League-Adj xG / 90', category: 'League-Adj & Context', defaultOp: '>=', defaultVal: 0.25, unit: '/90' },
  { field: 'non_penalty_xGoals_per90_adj', label: 'League-Adj NP-xG / 90', category: 'League-Adj & Context', defaultOp: '>=', defaultVal: 0.25, unit: '/90' },
  { field: 'xAssists_per90_adj', label: 'League-Adj xA / 90', category: 'League-Adj & Context', defaultOp: '>=', defaultVal: 0.15, unit: '/90' },
  { field: 'npxg_plus_xa_per90_adj', label: 'League-Adj NP-xGI / 90', category: 'League-Adj & Context', defaultOp: '>=', defaultVal: 0.35, unit: '/90' },
  { field: 'on_pitch_goal_diff_per90', label: 'On-Pitch Goal Diff / 90', category: 'League-Adj & Context', defaultOp: '>=', defaultVal: 0.20, unit: '/90' },
  { field: 'on_pitch_gd_shrunk', label: 'Shrunk On-Pitch Goal Diff / 90', category: 'League-Adj & Context', defaultOp: '>=', defaultVal: 0.15, unit: '/90' },
];

// Goalkeeper Metric Catalog - comprehensive catalog of all table columns & metrics
const GK_CATALOG = [
  // General & Competition
  { field: 'age', label: 'Age', category: 'General', defaultOp: '<=', defaultVal: 28, unit: 'yrs' },
  { field: 'minutes_played', label: 'Minutes Played', category: 'General', defaultOp: '>=', defaultVal: 900, unit: 'mins' },
  { field: 'data_freshness', label: 'Data Freshness (Fresh / Stale / New)', category: 'General', defaultOp: '=', defaultVal: 'Fresh', unit: '' },
  { field: 'is_stats_stale', label: 'Stale Stats Flag (1 = Unchanged)', category: 'General', defaultOp: '=', defaultVal: 0, unit: '' },
  { field: 'league_difficulty_coef', label: 'League Difficulty Coef', category: 'Competition', defaultOp: '>=', defaultVal: 0.70, unit: 'x' },
  { field: 'sample_reliability', label: 'Sample Reliability Factor', category: 'General', defaultOp: '>=', defaultVal: 0.25, unit: '' },

  // Financials
  { field: 'transfer_value_m', label: 'Transfer Value', category: 'Financials', defaultOp: '<=', defaultVal: 10, unit: '£M' },
  { field: 'wage_per_week_k', label: 'Wage Per Week', category: 'Financials', defaultOp: '<=', defaultVal: 20, unit: '£k' },
  { field: 'value_gap', label: 'Value Gap Index (Moneyball Gap)', category: 'Financials', defaultOp: '>=', defaultVal: 40.0, unit: '' },

  // Shot Stopping
  { field: 'shots_faced_per90', label: 'Shots Faced / 90', category: 'Shot Stopping', defaultOp: '>=', defaultVal: 4.0, unit: '/90' },
  { field: 'shots_faced_total', label: 'Shots Faced Total (Exposure)', category: 'Shot Stopping', defaultOp: '>=', defaultVal: 40, unit: 'shots' },
  { field: 'shot_difficulty', label: 'Shot Difficulty Faced (xGOT/Shot)', category: 'Shot Stopping', defaultOp: '>=', defaultVal: 0.35, unit: '' },
  { field: 'xgp_per_shot', label: 'xGP per Shot (Shot Prevention)', category: 'Shot Stopping', defaultOp: '>=', defaultVal: 0.05, unit: '/shot' },
  { field: 'xgp_per_shot_shrunk', label: 'xGP per Shot (Shrunk k=300)', category: 'Shot Stopping', defaultOp: '>=', defaultVal: 0.02, unit: '/shot' },
  { field: 'goals_vs_xgot_ratio', label: 'Goals Conceded / xGOT Ratio', category: 'Shot Stopping', defaultOp: '<=', defaultVal: 0.85, unit: '' },
  { field: 'xgp_per_season', label: 'Projected Goals Saved / Season', category: 'Shot Stopping', defaultOp: '>=', defaultVal: 4.0, unit: 'goals' },
  { field: 'xGoals_prevented_per90', label: 'xG Prevented / 90', category: 'Shot Stopping', defaultOp: '>=', defaultVal: 0.15, unit: '/90' },
  { field: 'saves_percentage', label: 'Save Percentage %', category: 'Shot Stopping', defaultOp: '>=', defaultVal: 0.72, unit: '%' },
  { field: 'saves_made_per90', label: 'Saves Made / 90', category: 'Shot Stopping', defaultOp: '>=', defaultVal: 3.0, unit: '/90' },
  { field: 'goals_conceded_per90', label: 'Goals Conceded / 90', category: 'Shot Stopping', defaultOp: '<=', defaultVal: 1.20, unit: '/90' },
  { field: 'xSave_rate', label: 'Expected Save Rate (xSave %)', category: 'Shot Stopping', defaultOp: '>=', defaultVal: 0.70, unit: '%' },

  // Handling & Sweeping
  { field: 'parry_rate', label: 'Parry Rate (Rebound Risk)', category: 'Handling & Sweeping', defaultOp: '<=', defaultVal: 0.65, unit: '' },
  { field: 'hold_rate_pct', label: 'Hold Rate % (Rebound Control)', category: 'Handling & Sweeping', defaultOp: '>=', defaultVal: 30.0, unit: '%' },
  { field: 'hold_rate_shrunk', label: 'Hold Rate (Shrunk k=150)', category: 'Handling & Sweeping', defaultOp: '>=', defaultVal: 0.30, unit: '' },
  { field: 'hold_rate_over_expected', label: 'Hold Rate Over Expected', category: 'Handling & Sweeping', defaultOp: '>=', defaultVal: 0.02, unit: '' },
  { field: 'sweeper_actions_per90', label: 'Sweeper Actions / 90 (Int+Clr)', category: 'Handling & Sweeping', defaultOp: '>=', defaultVal: 7.5, unit: '/90' },
  { field: 'sweeper_share', label: 'Proactive Sweeper Share', category: 'Handling & Sweeping', defaultOp: '>=', defaultVal: 0.05, unit: '' },
  { field: 'clearances_per90', label: 'Clearances / 90', category: 'Handling & Sweeping', defaultOp: '>=', defaultVal: 4.0, unit: '/90' },
  { field: 'interceptions_per90', label: 'Interceptions / 90', category: 'Handling & Sweeping', defaultOp: '>=', defaultVal: 1.0, unit: '/90' },
  { field: 'errors_leading_to_goal_per90', label: 'Errors Leading to Goal / 90', category: 'Handling & Sweeping', defaultOp: '<=', defaultVal: 0.05, unit: '/90' },

  // Distribution
  { field: 'passes_attempted_per90', label: 'Passes Attempted / 90', category: 'Distribution', defaultOp: '>=', defaultVal: 15.0, unit: '/90' },
  { field: 'completed_passes_per90', label: 'Completed Passes / 90', category: 'Distribution', defaultOp: '>=', defaultVal: 12.0, unit: '/90' },
  { field: 'pass_accuracy', label: 'Pass Accuracy %', category: 'Distribution', defaultOp: '>=', defaultVal: 0.65, unit: '%' },
  { field: 'giveaways_per90', label: 'Giveaways / 90 (Lost Buildup)', category: 'Distribution', defaultOp: '<=', defaultVal: 8.0, unit: '/90' },

  // Specialist
  { field: 'pen_save_shrunk', label: 'Penalty Save % (Shrunk k=20)', category: 'Specialist', defaultOp: '>=', defaultVal: 0.20, unit: '%' },
  { field: 'penalties_faced_per90', label: 'Penalties Faced / 90', category: 'Specialist', defaultOp: '>=', defaultVal: 0.10, unit: '/90' },
];


// Presets
const OUTFIELD_PRESETS: Record<string, { label: string; filters: ScreenerFilter[]; defaultSort: string }> = {
  default: {
    label: 'Default (All Qualified)',
    filters: [{ field: 'minutes_played', operator: '>=', value: 450 }],
    defaultSort: 'npxg_plus_xa_per90',
  },
  wonderkids: {
    label: '🌟 U21 Wonderkids (Age ≤ 21, xGI ≥ 0.35)',
    filters: [
      { field: 'age', operator: '<=', value: 21 },
      { field: 'npxg_plus_xa_per90', operator: '>=', value: 0.35 },
      { field: 'minutes_played', operator: '>=', value: 450 },
    ],
    defaultSort: 'npxg_plus_xa_per90',
  },
  moneyball: {
    label: '💎 Moneyball Value Gems (Cost/xGI ≤ £5k, Val ≤ £15M)',
    filters: [
      { field: 'cost_per_xgi', operator: '<=', value: 5000 },
      { field: 'transfer_value_m', operator: '<=', value: 15 },
      { field: 'npxg_plus_xa_per90', operator: '>=', value: 0.40 },
      { field: 'minutes_played', operator: '>=', value: 900 },
    ],
    defaultSort: 'cost_per_xgi',
  },
  value_gap: {
    label: '💎 Extreme Value Gaps (Value Gap ≥ +50, Val ≤ £15M)',
    filters: [
      { field: 'value_gap', operator: '>=', value: 50.0 },
      { field: 'transfer_value_m', operator: '<=', value: 15.0 },
      { field: 'minutes_played', operator: '>=', value: 900 },
    ],
    defaultSort: 'value_gap',
  },
  playmakers: {
    label: '🎯 Elite Playmakers (xA ≥ 0.20, PrPass ≥ 3.5)',
    filters: [
      { field: 'xAssists_per90', operator: '>=', value: 0.20 },
      { field: 'progressive_passes_per90', operator: '>=', value: 3.5 },
      { field: 'minutes_played', operator: '>=', value: 900 },
    ],
    defaultSort: 'xAssists_per90',
  },
  pressing: {
    label: '⚔️ High-Press Outfielders (Press Acc ≥ 25%, DefAct ≥ 3.5)',
    filters: [
      { field: 'pressure_accuracy', operator: '>=', value: 25.0 },
      { field: 'defensive_actions_per90', operator: '>=', value: 3.5 },
      { field: 'minutes_played', operator: '>=', value: 900 },
    ],
    defaultSort: 'defensive_actions_per90',
  },
  finishing: {
    label: '🎯 Clinical Finishers (Goals-xG Shrunk ≥ 0.05, NP-xG ≥ 0.25)',
    filters: [
      { field: 'goals_minus_xg_per90', operator: '>=', value: 0.05 },
      { field: 'non_penalty_xGoals_per90', operator: '>=', value: 0.25 },
      { field: 'minutes_played', operator: '>=', value: 900 },
    ],
    defaultSort: 'goals_minus_xg_per90',
  },
  ball_winners: {
    label: '🛡️ Ball Winners & Duelists (Duels Won ≥ 5.0, Non-Clr DefAct ≥ 3.0)',
    filters: [
      { field: 'duels_won_per90', operator: '>=', value: 5.0 },
      { field: 'non_clearance_def_actions_per90', operator: '>=', value: 3.0 },
      { field: 'minutes_played', operator: '>=', value: 900 },
    ],
    defaultSort: 'duels_won_per90',
  },
  aerial: {
    label: '🏰 Aerial Monsters (Aerial Won ≥ 2.5, Hdr% ≥ 50%)',
    filters: [
      { field: 'aerial_duels_won_per90', operator: '>=', value: 2.5 },
      { field: 'heading_accuracy', operator: '>=', value: 0.50 },
      { field: 'minutes_played', operator: '>=', value: 900 },
    ],
    defaultSort: 'aerial_duels_won_per90',
  },
  flank_progression: {
    label: '⚡ Flank Progression & Crosses (Prog Actions ≥ 5.0, Crosses ≥ 0.4)',
    filters: [
      { field: 'progressive_actions_per90', operator: '>=', value: 5.0 },
      { field: 'completed_crosses_per90', operator: '>=', value: 0.4 },
      { field: 'minutes_played', operator: '>=', value: 450 },
    ],
    defaultSort: 'progressive_actions_per90',
  },
  elite_competition: {
    label: '🏆 Tier 1 Elite Leagues (League Coef ≥ 0.90x)',
    filters: [
      { field: 'league_difficulty_coef', operator: '>=', value: 0.90 },
      { field: 'minutes_played', operator: '>=', value: 450 },
    ],
    defaultSort: 'npxg_plus_xa_per90',
  },
};

const GK_PRESETS: Record<string, { label: string; filters: ScreenerFilter[]; defaultSort: string }> = {
  gk_default: {
    label: 'Default (All Qualified Keepers)',
    filters: [{ field: 'minutes_played', operator: '>=', value: 450 }],
    defaultSort: 'xgp_per_shot_shrunk',
  },
  gk_shotstoppers: {
    label: '🧤 Elite Shot-Stoppers (xGP/Shot Shrunk ≥ 0.02, Goals/xGOT ≤ 0.85)',
    filters: [
      { field: 'xgp_per_shot_shrunk', operator: '>=', value: 0.02 },
      { field: 'goals_vs_xgot_ratio', operator: '<=', value: 0.85 },
      { field: 'minutes_played', operator: '>=', value: 450 },
    ],
    defaultSort: 'xgp_per_shot_shrunk',
  },
  gk_sweepers: {
    label: '🧹 Proactive Sweeper-Keepers (Sweeper Actions ≥ 7.0/90, Pass Acc ≥ 70%)',
    filters: [
      { field: 'sweeper_actions_per90', operator: '>=', value: 7.0 },
      { field: 'pass_accuracy', operator: '>=', value: 0.70 },
      { field: 'minutes_played', operator: '>=', value: 450 },
    ],
    defaultSort: 'sweeper_actions_per90',
  },
  gk_bargains: {
    label: '💎 Bargain Keepers (Valuation ≤ £5M, Projected Goals Saved ≥ 3.0)',
    filters: [
      { field: 'transfer_value_m', operator: '<=', value: 5.0 },
      { field: 'xgp_per_season', operator: '>=', value: 3.0 },
      { field: 'minutes_played', operator: '>=', value: 450 },
    ],
    defaultSort: 'xgp_per_season',
  },
  gk_rebound: {
    label: '🛡️ Safe Hands & Handling (Hold Over Exp ≥ 0, Parry Rate ≤ 0.65)',
    filters: [
      { field: 'hold_rate_over_expected', operator: '>=', value: 0.0 },
      { field: 'parry_rate', operator: '<=', value: 0.65 },
      { field: 'minutes_played', operator: '>=', value: 450 },
    ],
    defaultSort: 'hold_rate_over_expected',
  },
  gk_penalties: {
    label: '🧤 Penalty Specialists (Pen Save Shrunk ≥ 20%)',
    filters: [
      { field: 'pen_save_shrunk', operator: '>=', value: 0.20 },
      { field: 'minutes_played', operator: '>=', value: 450 },
    ],
    defaultSort: 'pen_save_shrunk',
  },
  gk_elite_competition: {
    label: '🏆 Tier 1 Elite Leagues (League Coef ≥ 0.90x)',
    filters: [
      { field: 'league_difficulty_coef', operator: '>=', value: 0.90 },
      { field: 'minutes_played', operator: '>=', value: 450 },
    ],
    defaultSort: 'xgp_per_shot_shrunk',
  },
};

const OUTFIELD_TABS = [
  'Overview',
  'Attacking',
  'Creation',
  'Crossing & Retention',
  'Defending',
  'Pressing & Discipline',
  'Physical',
  'League-Adj & Context',
  'Valuation',
];
const GK_TABS = ['Overview', 'Shot Stopping', 'Handling & Sweeping', 'Distribution', 'Valuation'];

function ScreenerContent() {
  const searchParams = useSearchParams();
  const modeParam = searchParams.get('mode');
  const presetParam = searchParams.get('preset');
  const posParam = searchParams.get('position');
  const sortParam = searchParams.get('sortBy');
  const sortOrderParam = searchParams.get('sortOrder');
  const tabParam = searchParams.get('tab');
  const fromParam = searchParams.get('from');

  const initialIsGK = modeParam === 'gk';
  const [targetType, setTargetType] = useState<'outfield' | 'goalkeeper'>(
    initialIsGK ? 'goalkeeper' : 'outfield'
  );
  const isGK = targetType === 'goalkeeper';

  const presets = isGK ? GK_PRESETS : OUTFIELD_PRESETS;
  const metricCatalog = isGK ? GK_CATALOG : OUTFIELD_CATALOG;
  const viewTabs = isGK ? GK_TABS : OUTFIELD_TABS;

  const [currentPreset, setCurrentPreset] = useState<string>(() => {
    if (initialIsGK) {
      return presetParam && GK_PRESETS[presetParam] ? presetParam : 'gk_default';
    }
    return presetParam && OUTFIELD_PRESETS[presetParam] ? presetParam : 'default';
  });

  const [activeFilters, setActiveFilters] = useState<ScreenerFilter[]>(() => {
    if (initialIsGK) {
      const pKey = presetParam && GK_PRESETS[presetParam] ? presetParam : 'gk_default';
      return [...GK_PRESETS[pKey].filters];
    }
    const pKey = presetParam && OUTFIELD_PRESETS[presetParam] ? presetParam : 'default';
    return [...OUTFIELD_PRESETS[pKey].filters];
  });

  const [selectedPosition, setSelectedPosition] = useState<string>(
    posParam || (initialIsGK ? 'Goalkeeper' : 'ALL')
  );
  const [selectedCoef, setSelectedCoef] = useState<string>('ALL');
  const [selectedFreshness, setSelectedFreshness] = useState<string>('ALL');
  const [search, setSearch] = useState<string>('');
  const [activeTab, setActiveTab] = useState<string>(tabParam || 'Overview');
  const [sortBy, setSortBy] = useState<string>(() => {
    if (sortParam) return sortParam;
    if (initialIsGK) {
      const pKey = presetParam && GK_PRESETS[presetParam] ? presetParam : 'gk_default';
      return GK_PRESETS[pKey].defaultSort;
    }
    const pKey = presetParam && OUTFIELD_PRESETS[presetParam] ? presetParam : 'default';
    return OUTFIELD_PRESETS[pKey].defaultSort;
  });
  const [sortOrder, setSortOrder] = useState<string>(sortOrderParam || 'DESC');
  const [diagnosisContext, setDiagnosisContext] = useState<string | null>(fromParam || null);
  const [page, setPage] = useState<number>(1);
  const [pageSize, setPageSize] = useState<number>(30);

  const [players, setPlayers] = useState<PlayerRow[]>([]);
  const [totalCount, setTotalCount] = useState<number>(0);
  const [totalPages, setTotalPages] = useState<number>(1);
  const [loading, setLoading] = useState<boolean>(true);
  const [onlyShortlisted, setOnlyShortlisted] = useState<boolean>(false);
  const { shortlist, toggle: toggleShortlist, isShortlisted } = useShortlist();

  // Synchronize when URL searchParams update
  useEffect(() => {
    const mode = searchParams.get('mode');
    const preset = searchParams.get('preset');
    const pos = searchParams.get('position');
    const sort = searchParams.get('sortBy');
    const order = searchParams.get('sortOrder');
    const tab = searchParams.get('tab');
    const from = searchParams.get('from');

    if (mode || preset || pos || from) {
      const isModeGK = mode === 'gk';
      setTargetType(isModeGK ? 'goalkeeper' : 'outfield');

      const pKey = isModeGK
        ? preset && GK_PRESETS[preset] ? preset : 'gk_default'
        : preset && OUTFIELD_PRESETS[preset] ? preset : 'default';

      setCurrentPreset(pKey);
      const pObj = isModeGK ? GK_PRESETS[pKey] : OUTFIELD_PRESETS[pKey];
      if (pObj) {
        setActiveFilters([...pObj.filters]);
        setSortBy(sort || pObj.defaultSort);
      }
      setSelectedPosition(pos || (isModeGK ? 'Goalkeeper' : 'ALL'));
      if (order) setSortOrder(order);
      if (tab) setActiveTab(tab);
      setDiagnosisContext(from || null);
      setPage(1);
    }
  }, [searchParams]);

  // Popover & modal
  const [showAddFilterModal, setShowAddFilterModal] = useState<boolean>(false);
  const [catalogSearch, setCatalogSearch] = useState<string>('');
  const [editingFilterIdx, setEditingFilterIdx] = useState<number | null>(null);
  const [editOp, setEditOp] = useState<string>('>=');
  const [editVal, setEditVal] = useState<string>('');
  const popoverRef = useRef<HTMLDivElement>(null);

  // Close editing popover on outside click
  useEffect(() => {
    function handleClickOutside(e: MouseEvent) {
      if (popoverRef.current && !popoverRef.current.contains(e.target as Node)) {
        setEditingFilterIdx(null);
      }
    }
    document.addEventListener('mousedown', handleClickOutside);
    return () => document.removeEventListener('mousedown', handleClickOutside);
  }, []);

  // Fetch screened data
  const fetchScreenedPlayers = async () => {
    setLoading(true);
    try {
      const effectiveFilters = [...activeFilters];
      if (!isGK && selectedPosition !== 'ALL') {
        if (selectedPosition === 'FLANK_DEF') {
          effectiveFilters.push({
            field: 'position',
            operator: 'in',
            value: ['Left Defender', 'Right Defender', 'Left Wingback', 'Right Wingback'],
          });
        } else {
          effectiveFilters.push({
            field: 'position',
            operator: '=',
            value: selectedPosition,
          });
        }
      }

      if (selectedCoef !== 'ALL') {
        effectiveFilters.push({
          field: 'league_difficulty_coef',
          operator: '>=',
          value: parseFloat(selectedCoef),
        });
      }

      if (selectedFreshness !== 'ALL') {
        if (selectedFreshness === 'EXCLUDE_STALE') {
          effectiveFilters.push({
            field: 'is_stats_stale',
            operator: '=',
            value: 0,
          });
        } else if (selectedFreshness === 'FRESH') {
          effectiveFilters.push({
            field: 'data_freshness',
            operator: '=',
            value: 'Fresh',
          });
        } else if (selectedFreshness === 'STALE') {
          effectiveFilters.push({
            field: 'is_stats_stale',
            operator: '=',
            value: 1,
          });
        } else if (selectedFreshness === 'NEW') {
          effectiveFilters.push({
            field: 'data_freshness',
            operator: '=',
            value: 'New',
          });
        }
      }

      const res = await fetch('/api/screener', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          targetType,
          filters: effectiveFilters,
          search,
          playerKeys: onlyShortlisted ? shortlist.map((s) => s.player_key) : undefined,
          sortBy,
          sortOrder,
          page,
          pageSize,
        }),
      });

      const json = await res.json();
      setPlayers(json.players || []);
      if (json.pagination) {
        setTotalCount(json.pagination.total);
        setTotalPages(json.pagination.totalPages);
      }
    } catch (err) {
      console.error('Screener fetch error:', err);
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    const timer = setTimeout(() => {
      fetchScreenedPlayers();
    }, 200);
    return () => clearTimeout(timer);
  }, [targetType, activeFilters, selectedPosition, selectedCoef, selectedFreshness, onlyShortlisted, shortlist.length, search, sortBy, sortOrder, page, pageSize]);

  // Handle Target Type Switch (Outfield vs Goalkeeper)
  const handleSwitchTargetType = (type: 'outfield' | 'goalkeeper') => {
    setTargetType(type);
    const newIsGK = type === 'goalkeeper';
    const newPresetKey = newIsGK ? 'gk_default' : 'default';
    const newPreset = newIsGK ? GK_PRESETS.gk_default : OUTFIELD_PRESETS.default;

    setCurrentPreset(newPresetKey);
    setActiveFilters([...newPreset.filters]);
    setSortBy(newPreset.defaultSort);
    setSortOrder('DESC');
    setActiveTab('Overview');
    setSelectedPosition(newIsGK ? 'Goalkeeper' : 'ALL');
    setSelectedCoef('ALL');
    setPage(1);
  };

  // Handle Preset selection
  const handleSelectPreset = (presetKey: string) => {
    setCurrentPreset(presetKey);
    const preset = presets[presetKey];
    if (preset) {
      setActiveFilters([...preset.filters]);
      setSortBy(preset.defaultSort);
      setSortOrder('DESC');
      setPage(1);
    }
  };

  // Add new filter
  const handleAddFilter = (metric: typeof OUTFIELD_CATALOG[0]) => {
    const exists = activeFilters.some((f) => f.field === metric.field);
    if (!exists) {
      setActiveFilters([
        ...activeFilters,
        {
          field: metric.field,
          operator: metric.defaultOp as any,
          value: metric.defaultVal,
        },
      ]);
    }
    setShowAddFilterModal(false);
    setPage(1);
  };

  // Remove filter
  const handleRemoveFilter = (index: number) => {
    setActiveFilters(activeFilters.filter((_, i) => i !== index));
    setPage(1);
  };

  // Open edit popover
  const handleStartEditFilter = (index: number) => {
    const f = activeFilters[index];
    setEditingFilterIdx(index);
    setEditOp(f.operator);
    setEditVal(f.value.toString());
  };

  // Save edit filter
  const handleSaveEditFilter = () => {
    if (editingFilterIdx === null) return;
    const currentFilter = activeFilters[editingFilterIdx];
    const stringFields = new Set(['data_freshness', 'contracted', 'league', 'club_name', 'position']);
    const isStringField = stringFields.has(currentFilter.field);
    const parsedValue = isStringField ? editVal.trim() : parseFloat(editVal);

    if (isStringField ? String(parsedValue).length > 0 : !isNaN(parsedValue as number)) {
      const updated = [...activeFilters];
      updated[editingFilterIdx] = {
        ...currentFilter,
        operator: editOp as ScreenerFilter['operator'],
        value: parsedValue,
      };
      setActiveFilters(updated);
    }
    setEditingFilterIdx(null);
    setPage(1);
  };

  // Sorting
  const handleSort = (col: string) => {
    if (sortBy === col) {
      setSortOrder(sortOrder === 'DESC' ? 'ASC' : 'DESC');
    } else {
      setSortBy(col);
      setSortOrder('DESC');
    }
    setPage(1);
  };

  // Quick toggle / edit filter from table column header
  const handleToggleColumnFilter = (colKey: string, e: React.MouseEvent) => {
    e.stopPropagation();
    const existingIdx = activeFilters.findIndex((f) => f.field === colKey);
    if (existingIdx !== -1) {
      handleStartEditFilter(existingIdx);
    } else {
      const metric = metricCatalog.find((m) => m.field === colKey);
      if (metric) {
        const newFilter: ScreenerFilter = {
          field: metric.field,
          operator: metric.defaultOp as any,
          value: metric.defaultVal,
        };
        const nextFilters = [...activeFilters, newFilter];
        setActiveFilters(nextFilters);
        handleStartEditFilter(nextFilters.length - 1);
        setPage(1);
      }
    }
  };

  const renderSortTh = (
    colKey: string,
    label: string,
    align: 'left' | 'right' | 'center' = 'right',
    minWidth?: string
  ) => {
    const isSorted = sortBy === colKey;
    const catalogItem = metricCatalog.find((m) => m.field === colKey);
    const activeFilterIdx = activeFilters.findIndex((f) => f.field === colKey);
    const hasFilter = activeFilterIdx !== -1;
    const activeFilter = hasFilter ? activeFilters[activeFilterIdx] : null;

    return (
      <th
        style={{
          textAlign: align,
          color: isSorted ? '#fbbf24' : hasFilter ? (isGK ? '#34d399' : '#38bdf8') : 'var(--text-muted)',
          fontWeight: isSorted || hasFilter ? 700 : 600,
          background: isSorted
            ? 'rgba(251, 191, 36, 0.08)'
            : hasFilter
              ? (isGK ? 'rgba(16, 185, 129, 0.08)' : 'rgba(56, 189, 248, 0.08)')
              : undefined,
          borderBottom: isSorted
            ? '2px solid #fbbf24'
            : hasFilter
              ? (isGK ? '2px solid #10b981' : '2px solid #38bdf8')
              : undefined,
          minWidth: minWidth,
          userSelect: 'none',
          transition: 'all 0.15s ease',
          padding: '0.65rem 0.5rem',
        }}
      >
        <div
          style={{
            display: 'inline-flex',
            alignItems: 'center',
            gap: '0.35rem',
            justifyContent: align === 'right' ? 'flex-end' : align === 'center' ? 'center' : 'flex-start',
            width: '100%',
          }}
        >
          <span
            onClick={() => handleSort(colKey)}
            style={{
              cursor: 'pointer',
              display: 'inline-flex',
              alignItems: 'center',
              gap: '0.25rem',
            }}
            title={`Sort by ${label} (${isSorted ? (sortOrder === 'DESC' ? 'High to Low (click to reverse)' : 'Low to High (click to reverse)') : 'Click to sort'})`}
          >
            <span>{label}</span>
            {isSorted ? (
              sortOrder === 'DESC' ? (
                <ArrowDown size={12} color="#fbbf24" />
              ) : (
                <ArrowUp size={12} color="#fbbf24" />
              )
            ) : (
              <ArrowUpDown size={11} style={{ opacity: 0.3 }} />
            )}
          </span>

          {catalogItem && (
            <button
              type="button"
              onClick={(e) => handleToggleColumnFilter(colKey, e)}
              title={
                hasFilter
                  ? `Filter active: ${activeFilter?.operator} ${activeFilter?.value}. Click to edit or remove.`
                  : `Screen by ${label} (Click to set filter threshold)`
              }
              style={{
                display: 'inline-flex',
                alignItems: 'center',
                gap: '2px',
                padding: hasFilter ? '2px 5px' : '2px 4px',
                borderRadius: '4px',
                background: hasFilter
                  ? (isGK ? 'rgba(16, 185, 129, 0.25)' : 'rgba(56, 189, 248, 0.25)')
                  : 'rgba(255, 255, 255, 0.05)',
                border: hasFilter
                  ? `1px solid ${isGK ? '#10b981' : '#38bdf8'}`
                  : '1px solid rgba(255, 255, 255, 0.1)',
                color: hasFilter ? (isGK ? '#34d399' : '#38bdf8') : 'var(--text-dim)',
                cursor: 'pointer',
                fontSize: '0.62rem',
                fontWeight: 700,
                transition: 'all 0.15s ease',
              }}
            >
              <Filter size={10} color={hasFilter ? (isGK ? '#34d399' : '#38bdf8') : 'currentColor'} />
              {hasFilter && (
                <span>
                  {activeFilter?.operator}{activeFilter?.value}
                </span>
              )}
            </button>
          )}
        </div>
      </th>
    );
  };

  const getTdSortStyle = (colKey: string, defaultColor?: string) => {
    const isSorted = sortBy === colKey;
    return {
      textAlign: 'right' as const,
      fontWeight: isSorted ? 700 : undefined,
      color: isSorted ? '#fbbf24' : (defaultColor || undefined),
      background: isSorted ? 'rgba(251, 191, 36, 0.05)' : undefined,
    };
  };

  // CSV Export
  const handleExportCSV = () => {
    if (players.length === 0) return;
    const headers = isGK
      ? ['Player', 'Freshness', 'Club', 'League', 'Age', 'Minutes', 'Value (£M)', 'Wage (£k)', 'xG Prevented/90', 'Save %', 'Shot-Stop Delta', 'Hold Rate %', 'Sweeper Index', 'Pass Acc %']
      : [
          'Player', 'Freshness', 'Position', 'Club', 'League', 'League Coef', 'Contracted', 'Age', 'Minutes',
          'Value (£M)', 'Wage (£k)', 'Cost/xGI', 'xGI/£M', 'Value Gap',
          'Goals/90', 'xG/90', 'NP-xG/90', 'Assists/90', 'xA/90', 'NP-xG+xA/90', 'Adj NP-xGI/90',
          'Prog Passes/90', 'Prog Actions/90', 'Key Passes/90', 'Completed Crosses/90', 'Net Ball Security',
          'Def Actions/90', 'Duels Won/90', 'Aerials Won/90', 'Press Acc %', 'Discipline Index', 'On-Pitch GD (Shrunk)',
        ];

    const rows = players.map((p) =>
      isGK
        ? [
          `"${p.player_name}"`,
          `"${p.data_freshness || 'Fresh'}"`,
          `"${p.club_name}"`,
          `"${p.league}"`,
          p.age,
          p.minutes_played,
          p.transfer_value_m || 0,
          p.wage_per_week_k || 0,
          p.xGoals_prevented_per90 || 0,
          p.saves_percentage || 0,
          p.shot_stopping_delta || 0,
          p.hold_rate_pct || 0,
          p.sweeper_index || 0,
          p.pass_accuracy || 0,
        ]
        : [
            `"${p.player_name}"`,
            `"${p.data_freshness || 'Fresh'}"`,
            `"${p.position}"`,
            `"${p.club_name}"`,
            `"${p.league}"`,
            p.league_difficulty_coef ?? 1,
            `"${p.contracted || ''}"`,
            p.age,
            p.minutes_played,
            p.transfer_value_m ?? '',
            p.wage_per_week_k ?? '',
            p.cost_per_xgi ?? '',
            p.xgi_per_cost_m ?? '',
            p.value_gap ?? '',
            p.goals_per90 ?? 0,
            p.xGoals_per90 ?? 0,
            p.non_penalty_xGoals_per90 ?? 0,
            p.assists_per90 ?? 0,
            (p.xAssists_per90 ?? p.xAssits_per90) ?? 0,
            p.npxg_plus_xa_per90 ?? 0,
            p.npxg_plus_xa_per90_adj ?? 0,
            p.progressive_passes_per90 ?? 0,
            p.progressive_actions_per90 ?? 0,
            p.open_play_key_passes_per90 ?? 0,
            p.completed_crosses_per90 ?? 0,
            p.net_ball_security ?? 0,
            p.defensive_actions_per90 ?? 0,
            p.duels_won_per90 ?? 0,
            p.aerial_duels_won_per90 ?? 0,
            p.pressure_accuracy ?? 0,
            p.discipline_index ?? 0,
            p.on_pitch_gd_shrunk ?? 0,
          ]
    );

    const csvContent = 'data:text/csv;charset=utf-8,' + [headers.join(','), ...rows.map((r) => r.join(','))].join('\n');
    const encodedUri = encodeURI(csvContent);
    const link = document.createElement('a');
    link.setAttribute('href', encodedUri);
    link.setAttribute('download', `fm_scouted_${targetType}_${activeTab.toLowerCase()}.csv`);
    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);
  };

  const getMetricLabel = (field: string) => {
    const found = metricCatalog.find((m) => m.field === field);
    return found ? found.label : field.replace(/_/g, ' ');
  };

  return (
    <div className="animate-fade-in" style={{ display: 'flex', flexDirection: 'column', gap: '1.25rem' }}>
      {/* 1. TOP BAR: Mode Switcher (Outfield vs GK), Screen Presets, Actions */}
      <div
        style={{
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          flexWrap: 'wrap',
          gap: '1rem',
          borderBottom: '1px solid rgba(255, 255, 255, 0.08)',
          paddingBottom: '0.85rem',
        }}
      >
        <div style={{ display: 'flex', alignItems: 'center', gap: '1.25rem', flexWrap: 'wrap' }}>
          <div>
            <div style={{ fontSize: '0.72rem', color: 'var(--text-dim)', fontWeight: 700, textTransform: 'uppercase', letterSpacing: '0.05em' }}>
              PRO QUANT TERMINAL
            </div>
            <h1 style={{ fontSize: '1.6rem', fontWeight: 800, color: '#fff', letterSpacing: '-0.02em', display: 'flex', alignItems: 'center', gap: '0.45rem' }}>
              <span>Player Screener</span>
            </h1>
          </div>

          {/* TARGET TYPE SWITCHER (Outfield vs Goalkeeper) */}
          <div style={{ display: 'flex', background: 'rgba(255, 255, 255, 0.06)', padding: '3px', borderRadius: '8px', border: '1px solid rgba(255, 255, 255, 0.1)' }}>
            <button
              onClick={() => handleSwitchTargetType('outfield')}
              style={{
                padding: '0.4rem 0.85rem',
                fontSize: '0.8rem',
                fontWeight: 700,
                borderRadius: '6px',
                color: !isGK ? '#fff' : 'var(--text-muted)',
                background: !isGK ? '#0284c7' : 'transparent',
                display: 'flex',
                alignItems: 'center',
                gap: '0.35rem',
                transition: 'all 0.15s ease',
              }}
            >
              <span>⚽ Outfield Players</span>
              <span style={{ fontSize: '0.68rem', opacity: 0.8 }}>10,504</span>
            </button>
            <button
              onClick={() => handleSwitchTargetType('goalkeeper')}
              style={{
                padding: '0.4rem 0.85rem',
                fontSize: '0.8rem',
                fontWeight: 700,
                borderRadius: '6px',
                color: isGK ? '#fff' : 'var(--text-muted)',
                background: isGK ? 'linear-gradient(135deg, #10b981, #059669)' : 'transparent',
                display: 'flex',
                alignItems: 'center',
                gap: '0.35rem',
                transition: 'all 0.15s ease',
              }}
            >
              <span>🧤 Goalkeepers</span>
              <span style={{ fontSize: '0.68rem', opacity: 0.8 }}>855</span>
            </button>
          </div>

          {/* Preset Selector Dropdown */}
          <div style={{ position: 'relative' }}>
            <select
              value={currentPreset}
              onChange={(e) => handleSelectPreset(e.target.value)}
              style={{
                background: 'rgba(255, 255, 255, 0.05)',
                border: '1px solid rgba(255, 255, 255, 0.15)',
                borderRadius: '8px',
                padding: '0.45rem 2rem 0.45rem 0.85rem',
                color: '#fff',
                fontWeight: 700,
                fontSize: '0.85rem',
                cursor: 'pointer',
                appearance: 'none',
              }}
            >
              {Object.entries(presets).map(([k, p]) => (
                <option key={k} value={k} style={{ background: '#131722', color: '#fff' }}>
                  {p.label}
                </option>
              ))}
            </select>
            <ChevronDown size={14} style={{ position: 'absolute', right: '0.75rem', top: '50%', transform: 'translateY(-50%)', pointerEvents: 'none', color: 'var(--text-dim)' }} />
          </div>
        </div>

        {/* Right Top Actions */}
        <div style={{ display: 'flex', alignItems: 'center', gap: '0.6rem' }}>
          <button
            onClick={() => {
              setDiagnosisContext(null);
              setSelectedPosition(isGK ? 'Goalkeeper' : 'ALL');
              setSelectedCoef('ALL');
              handleSelectPreset(isGK ? 'gk_default' : 'default');
            }}
            className="btn-secondary"
            style={{ padding: '0.4rem 0.75rem', fontSize: '0.78rem' }}
            title="Reset filters to default"
          >
            <RotateCcw size={14} />
            <span>Reset</span>
          </button>
          <button
            onClick={handleExportCSV}
            className="btn-primary"
            style={{ padding: '0.4rem 0.85rem', fontSize: '0.78rem' }}
            title="Export filtered players to CSV"
          >
            <Download size={14} />
            <span>Export CSV</span>
          </button>
        </div>
      </div>

      {/* TACTICAL DIAGNOSIS SOLUTION BANNER */}
      {diagnosisContext && (
        <div
          style={{
            background: 'linear-gradient(135deg, rgba(2, 132, 199, 0.16), rgba(99, 102, 241, 0.16))',
            border: '1px solid rgba(56, 189, 248, 0.35)',
            borderRadius: '10px',
            padding: '0.85rem 1.25rem',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'space-between',
            flexWrap: 'wrap',
            gap: '0.75rem',
            boxShadow: '0 4px 20px rgba(0, 0, 0, 0.25)',
          }}
        >
          <div style={{ display: 'flex', alignItems: 'center', gap: '0.85rem' }}>
            <div
              style={{
                width: '36px',
                height: '36px',
                borderRadius: '8px',
                background: 'rgba(56, 189, 248, 0.2)',
                color: '#38bdf8',
                display: 'flex',
                alignItems: 'center',
                justifyContent: 'center',
                flexShrink: 0,
              }}
            >
              <Sparkles size={18} />
            </div>
            <div>
              <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem', flexWrap: 'wrap' }}>
                <span style={{ fontSize: '0.72rem', fontWeight: 800, color: '#38bdf8', textTransform: 'uppercase', letterSpacing: '0.05em' }}>
                  ⚡ Tactical Diagnosis Solution Active
                </span>
                <span style={{ fontSize: '0.72rem', padding: '1px 8px', borderRadius: '4px', background: 'rgba(56, 189, 248, 0.2)', color: '#bae6fd', fontWeight: 700 }}>
                  {diagnosisContext}
                </span>
              </div>
              <div style={{ fontSize: '0.825rem', color: '#e2e8f0', marginTop: '2px' }}>
                Target Profile: <strong style={{ color: '#fff' }}>{presets[currentPreset]?.label || currentPreset}</strong>
                {selectedPosition !== 'ALL' && (
                  <span> • Position: <strong style={{ color: '#38bdf8' }}>{selectedPosition === 'FLANK_DEF' ? 'Fullbacks & Wingbacks' : selectedPosition}</strong></span>
                )}
                {sortBy && (
                  <span> • Sorted by: <strong style={{ color: '#fbbf24' }}>{getMetricLabel(sortBy)}</strong> ({sortOrder === 'DESC' ? 'High → Low' : 'Low → High'})</span>
                )}
              </div>
            </div>
          </div>

          <div style={{ display: 'flex', alignItems: 'center', gap: '0.6rem' }}>
            <Link
              href="/squad-diagnosis"
              className="btn-secondary"
              style={{ padding: '0.4rem 0.85rem', fontSize: '0.78rem', textDecoration: 'none' }}
            >
              ← Back to Diagnosis
            </Link>
            <button
              onClick={() => {
                setDiagnosisContext(null);
                setSelectedPosition(isGK ? 'Goalkeeper' : 'ALL');
                setSelectedCoef('ALL');
                setSelectedFreshness('ALL');
                handleSelectPreset(isGK ? 'gk_default' : 'default');
              }}
              className="btn-secondary"
              style={{ padding: '0.4rem 0.85rem', fontSize: '0.78rem', background: 'rgba(255,255,255,0.08)' }}
              title="Reset all filters to default screener"
            >
              <RotateCcw size={13} />
              <span>Reset Filters</span>
            </button>
          </div>
        </div>
      )}

      {/* 2. TRADINGVIEW FILTER CHIP PILLS BAR */}
      <div
        style={{
          display: 'flex',
          alignItems: 'center',
          gap: '0.5rem',
          overflowX: 'auto',
          paddingBottom: '0.65rem',
          scrollbarWidth: 'thin',
        }}
        id="tradingview-filter-bar"
      >
        {/* Search Input pill */}
        <div style={{ position: 'relative', minWidth: '180px' }}>
          <Search size={13} style={{ position: 'absolute', left: '0.65rem', top: '50%', transform: 'translateY(-50%)', color: 'var(--text-dim)' }} />
          <input
            type="text"
            placeholder={isGK ? 'Search keeper or club...' : 'Search player or club...'}
            value={search}
            onChange={(e) => {
              setSearch(e.target.value);
              setPage(1);
            }}
            style={{
              width: '100%',
              background: 'rgba(255, 255, 255, 0.04)',
              border: '1px solid rgba(255, 255, 255, 0.12)',
              borderRadius: '9999px',
              padding: '0.35rem 0.65rem 0.35rem 1.85rem',
              color: '#fff',
              fontSize: '0.78rem',
            }}
          />
        </div>

        {/* Position Dropdown Chip (only in Outfield mode) */}
        {!isGK && (
          <div style={{ position: 'relative' }}>
            <select
              value={selectedPosition}
              onChange={(e) => {
                setSelectedPosition(e.target.value);
                setPage(1);
              }}
              style={{
                background: selectedPosition !== 'ALL' ? 'rgba(56, 189, 248, 0.15)' : 'rgba(255, 255, 255, 0.05)',
                border: selectedPosition !== 'ALL' ? '1px solid #38bdf8' : '1px solid rgba(255, 255, 255, 0.12)',
                borderRadius: '9999px',
                padding: '0.35rem 1.75rem 0.35rem 0.85rem',
                color: selectedPosition !== 'ALL' ? '#38bdf8' : 'var(--text-muted)',
                fontSize: '0.78rem',
                fontWeight: 600,
                cursor: 'pointer',
                appearance: 'none',
                whiteSpace: 'nowrap',
              }}
            >
              <option value="ALL" style={{ background: '#131722', color: '#fff' }}>Position: All Outfield</option>
              <option value="FLANK_DEF" style={{ background: '#131722', color: '#38bdf8', fontWeight: 700 }}>⚡ Fullbacks &amp; Wingbacks (L/R DF &amp; WB)</option>
              <optgroup label="Defenders" style={{ background: '#131722', color: '#94a3b8' }}>
                <option value="Central Defender" style={{ background: '#131722', color: '#fff' }}>Central Defender</option>
                <option value="Left Defender" style={{ background: '#131722', color: '#fff' }}>Left Defender</option>
                <option value="Right Defender" style={{ background: '#131722', color: '#fff' }}>Right Defender</option>
                <option value="Left Wingback" style={{ background: '#131722', color: '#fff' }}>Left Wingback</option>
                <option value="Right Wingback" style={{ background: '#131722', color: '#fff' }}>Right Wingback</option>
              </optgroup>
              <optgroup label="Midfielders" style={{ background: '#131722', color: '#94a3b8' }}>
                <option value="Defensive Midfielder" style={{ background: '#131722', color: '#fff' }}>Defensive Midfielder</option>
                <option value="Central Midfielder" style={{ background: '#131722', color: '#fff' }}>Central Midfielder</option>
                <option value="Central Attacking Midfielder" style={{ background: '#131722', color: '#fff' }}>Central Attacking Midfielder</option>
                <option value="Left Midfielder" style={{ background: '#131722', color: '#fff' }}>Left Midfielder</option>
                <option value="Right Midfielder" style={{ background: '#131722', color: '#fff' }}>Right Midfielder</option>
              </optgroup>
              <optgroup label="Attackers &amp; Wingers" style={{ background: '#131722', color: '#94a3b8' }}>
                <option value="Striker" style={{ background: '#131722', color: '#fff' }}>Striker</option>
                <option value="Left Attacking Midfielder" style={{ background: '#131722', color: '#fff' }}>Left Winger / AM</option>
                <option value="Right Attacking Midfielder" style={{ background: '#131722', color: '#fff' }}>Right Winger / AM</option>
              </optgroup>
            </select>
            <ChevronDown size={12} style={{ position: 'absolute', right: '0.65rem', top: '50%', transform: 'translateY(-50%)', pointerEvents: 'none', color: 'var(--text-dim)' }} />
          </div>
        )}

        {/* League Difficulty Coef Dropdown Chip */}
        <div style={{ position: 'relative' }}>
          <select
            value={selectedCoef}
            onChange={(e) => {
              setSelectedCoef(e.target.value);
              setPage(1);
            }}
            style={{
              background: selectedCoef !== 'ALL' ? 'rgba(16, 185, 129, 0.15)' : 'rgba(255, 255, 255, 0.05)',
              border: selectedCoef !== 'ALL' ? '1px solid #10b981' : '1px solid rgba(255, 255, 255, 0.12)',
              borderRadius: '9999px',
              padding: '0.35rem 1.75rem 0.35rem 0.85rem',
              color: selectedCoef !== 'ALL' ? '#34d399' : 'var(--text-muted)',
              fontSize: '0.78rem',
              fontWeight: 600,
              cursor: 'pointer',
              appearance: 'none',
              whiteSpace: 'nowrap',
            }}
          >
            <option value="ALL" style={{ background: '#131722', color: '#fff' }}>League Coef: All Levels</option>
            <option value="0.9" style={{ background: '#131722', color: '#34d399', fontWeight: 700 }}>🏆 Tier 1 Elite (≥ 0.90x)</option>
            <option value="0.7" style={{ background: '#131722', color: '#fff' }}>🥈 Tier 2 &amp; Above (≥ 0.70x)</option>
            <option value="0.6" style={{ background: '#131722', color: '#fff' }}>🥉 Tier 3 &amp; Above (≥ 0.60x)</option>
            <option value="0.4" style={{ background: '#131722', color: '#fff' }}>⚽ Semi-Pro &amp; Above (≥ 0.40x)</option>
          </select>
          <ChevronDown size={12} style={{ position: 'absolute', right: '0.65rem', top: '50%', transform: 'translateY(-50%)', pointerEvents: 'none', color: 'var(--text-dim)' }} />
        </div>

        {/* Data Freshness Dropdown Chip */}
        <div style={{ position: 'relative' }}>
          <select
            value={selectedFreshness}
            onChange={(e) => {
              setSelectedFreshness(e.target.value);
              setPage(1);
            }}
            style={{
              background: selectedFreshness !== 'ALL' ? 'rgba(251, 191, 36, 0.15)' : 'rgba(255, 255, 255, 0.05)',
              border: selectedFreshness !== 'ALL' ? '1px solid #fbbf24' : '1px solid rgba(255, 255, 255, 0.12)',
              borderRadius: '9999px',
              padding: '0.35rem 1.75rem 0.35rem 0.85rem',
              color: selectedFreshness !== 'ALL' ? '#fbbf24' : 'var(--text-muted)',
              fontSize: '0.78rem',
              fontWeight: 600,
              cursor: 'pointer',
              appearance: 'none',
              whiteSpace: 'nowrap',
            }}
          >
            <option value="ALL" style={{ background: '#131722', color: '#fff' }}>Freshness: All Data</option>
            <option value="EXCLUDE_STALE" style={{ background: '#131722', color: '#34d399', fontWeight: 600 }}>✨ Exclude Stale (Live Season Only)</option>
            <option value="FRESH" style={{ background: '#131722', color: '#38bdf8' }}>⚡ Fresh Season Stats Only</option>
            <option value="STALE" style={{ background: '#131722', color: '#fbbf24' }}>⚠️ Unchanged / Stale (Matches Last Season)</option>
            <option value="NEW" style={{ background: '#131722', color: '#a78bfa' }}>🆕 First Season in Warehouse</option>
          </select>
          <ChevronDown size={12} style={{ position: 'absolute', right: '0.65rem', top: '50%', transform: 'translateY(-50%)', pointerEvents: 'none', color: selectedFreshness !== 'ALL' ? '#fbbf24' : 'var(--text-dim)' }} />
        </div>

        {/* In Shortlist Filter Chip */}
        <button
          type="button"
          onClick={() => {
            setOnlyShortlisted((prev) => !prev);
            setPage(1);
          }}
          title="Filter table to players saved in your Shortlist"
          style={{
            display: 'inline-flex',
            alignItems: 'center',
            gap: '0.35rem',
            background: onlyShortlisted ? 'rgba(245, 158, 11, 0.18)' : 'rgba(255, 255, 255, 0.05)',
            border: onlyShortlisted ? '1px solid #f59e0b' : '1px solid rgba(255, 255, 255, 0.12)',
            borderRadius: '9999px',
            padding: '0.35rem 0.8rem',
            color: onlyShortlisted ? '#f59e0b' : 'var(--text-muted)',
            fontSize: '0.78rem',
            fontWeight: 600,
            cursor: 'pointer',
            whiteSpace: 'nowrap',
          }}
        >
          <Star size={12} fill={onlyShortlisted ? '#f59e0b' : 'none'} color={onlyShortlisted ? '#f59e0b' : 'currentColor'} />
          <span>In Shortlist{shortlist.length > 0 ? ` (${shortlist.length})` : ''}</span>
        </button>

        {/* ACTIVE FILTER PILLS */}
        {activeFilters.map((f, idx) => (
          <div
            key={`${f.field}-${idx}`}
            style={{
              display: 'inline-flex',
              alignItems: 'center',
              gap: '0.35rem',
              background: '#1a2233',
              border: '1px solid rgba(255, 255, 255, 0.4)',
              borderRadius: '9999px',
              padding: '0.3rem 0.5rem 0.3rem 0.75rem',
              fontSize: '0.78rem',
              color: '#fff',
              whiteSpace: 'nowrap',
              boxShadow: '0 2px 8px rgba(0,0,0,0.3)',
            }}
          >
            <span
              onClick={() => handleStartEditFilter(idx)}
              style={{ cursor: 'pointer', fontWeight: 600 }}
              title="Click to edit threshold"
            >
              {getMetricLabel(f.field)}{' '}
              <strong style={{ color: isGK ? '#34d399' : '#38bdf8' }}>
                {f.operator} {f.value}
              </strong>
            </span>
            <button
              onClick={() => handleRemoveFilter(idx)}
              style={{
                display: 'inline-flex',
                alignItems: 'center',
                justifyContent: 'center',
                width: '16px',
                height: '16px',
                borderRadius: '50%',
                background: 'rgba(255, 255, 255, 0.1)',
                color: 'var(--text-muted)',
                cursor: 'pointer',
                marginLeft: '2px',
              }}
              title="Remove filter"
            >
              <X size={10} />
            </button>
          </div>
        ))}

        {/* '+ Add Filter' Button Chip */}
        <button
          onClick={() => setShowAddFilterModal(true)}
          style={{
            display: 'inline-flex',
            alignItems: 'center',
            gap: '0.3rem',
            background: 'rgba(255, 255, 255, 0.05)',
            border: '1px dashed rgba(255, 255, 255, 0.25)',
            borderRadius: '9999px',
            padding: '0.35rem 0.75rem',
            fontSize: '0.78rem',
            fontWeight: 600,
            color: isGK ? '#34d399' : '#38bdf8',
            cursor: 'pointer',
            whiteSpace: 'nowrap',
          }}
        >
          <Plus size={13} />
          <span>{isGK ? 'Add GK Metric' : 'Add Outfield Metric'}</span>
        </button>
      </div>

      {/* FILTER EDIT MODAL */}
      {editingFilterIdx !== null && activeFilters[editingFilterIdx] && (
        <div
          style={{
            position: 'fixed',
            inset: 0,
            background: 'rgba(0, 0, 0, 0.65)',
            backdropFilter: 'blur(6px)',
            zIndex: 1050,
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            padding: '1.5rem',
          }}
          onClick={() => setEditingFilterIdx(null)}
        >
          <div
            ref={popoverRef}
            className="glass-card"
            style={{
              width: '100%',
              maxWidth: '400px',
              background: '#121827',
              border: `1px solid ${isGK ? '#10b981' : '#38bdf8'}`,
              borderRadius: '12px',
              padding: '1.5rem',
              boxShadow: '0 20px 48px rgba(0,0,0,0.85)',
            }}
            onClick={(e) => e.stopPropagation()}
          >
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '1.25rem' }}>
              <div>
                <div
                  style={{
                    fontSize: '0.68rem',
                    fontWeight: 700,
                    textTransform: 'uppercase',
                    color: isGK ? '#34d399' : '#38bdf8',
                    letterSpacing: '0.05em',
                  }}
                >
                  Edit Filter Metric
                </div>
                <h4 style={{ fontSize: '1.05rem', fontWeight: 800, color: '#fff', margin: '2px 0 0' }}>
                  {getMetricLabel(activeFilters[editingFilterIdx].field)}
                </h4>
              </div>
              <button
                type="button"
                onClick={() => setEditingFilterIdx(null)}
                style={{
                  background: 'transparent',
                  border: 'none',
                  color: 'var(--text-muted)',
                  cursor: 'pointer',
                }}
              >
                <X size={18} />
              </button>
            </div>

            <div style={{ display: 'flex', gap: '0.6rem', marginBottom: '1.5rem', alignItems: 'center' }}>
              <select
                value={editOp}
                onChange={(e) => setEditOp(e.target.value)}
                style={{
                  background: 'rgba(255, 255, 255, 0.08)',
                  border: '1px solid rgba(255, 255, 255, 0.2)',
                  borderRadius: '8px',
                  color: '#fff',
                  padding: '0.55rem 0.75rem',
                  fontSize: '0.85rem',
                  fontWeight: 600,
                  cursor: 'pointer',
                }}
              >
                {['contracted', 'league', 'club_name', 'data_freshness'].includes(activeFilters[editingFilterIdx].field) ? (
                  <>
                    <option value="=" style={{ background: '#121827' }}>= (Exact match)</option>
                    {activeFilters[editingFilterIdx].field !== 'data_freshness' && (
                      <option value="like" style={{ background: '#121827' }}>Contains (LIKE)</option>
                    )}
                  </>
                ) : (
                  <>
                    <option value=">=" style={{ background: '#121827' }}>&gt;= (At least)</option>
                    <option value="<=" style={{ background: '#121827' }}>&lt;= (At most)</option>
                    <option value=">" style={{ background: '#121827' }}>&gt; (Greater than)</option>
                    <option value="<" style={{ background: '#121827' }}>&lt; (Less than)</option>
                    <option value="=" style={{ background: '#121827' }}>= (Exactly)</option>
                  </>
                )}
              </select>

              <div style={{ flex: 1, position: 'relative' }}>
                {activeFilters[editingFilterIdx].field === 'data_freshness' ? (
                  <select
                    value={editVal}
                    onChange={(e) => setEditVal(e.target.value)}
                    style={{
                      width: '100%',
                      background: 'rgba(255, 255, 255, 0.08)',
                      border: '1px solid rgba(255, 255, 255, 0.2)',
                      borderRadius: '8px',
                      color: '#fff',
                      padding: '0.55rem 0.75rem',
                      fontSize: '0.95rem',
                      fontWeight: 700,
                    }}
                  >
                    <option value="Fresh" style={{ background: '#121827' }}>Fresh</option>
                    <option value="Stale" style={{ background: '#121827' }}>Stale</option>
                    <option value="New" style={{ background: '#121827' }}>New</option>
                  </select>
                ) : ['contracted', 'league', 'club_name'].includes(activeFilters[editingFilterIdx].field) ? (
                  <input
                    type="text"
                    autoFocus
                    value={editVal}
                    onChange={(e) => setEditVal(e.target.value)}
                    onKeyDown={(e) => {
                      if (e.key === 'Enter') handleSaveEditFilter();
                    }}
                    style={{
                      width: '100%',
                      background: 'rgba(255, 255, 255, 0.08)',
                      border: '1px solid rgba(255, 255, 255, 0.2)',
                      borderRadius: '8px',
                      color: '#fff',
                      padding: '0.55rem 0.75rem',
                      fontSize: '0.95rem',
                      fontWeight: 700,
                      outline: 'none',
                    }}
                  />
                ) : (
                  <input
                    type="number"
                    step="any"
                    autoFocus
                    value={editVal}
                    onChange={(e) => setEditVal(e.target.value)}
                    onKeyDown={(e) => {
                      if (e.key === 'Enter') handleSaveEditFilter();
                    }}
                    style={{
                      width: '100%',
                      background: 'rgba(255, 255, 255, 0.08)',
                      border: '1px solid rgba(255, 255, 255, 0.2)',
                      borderRadius: '8px',
                      color: '#fff',
                      padding: '0.55rem 0.75rem',
                      fontSize: '0.95rem',
                      fontWeight: 700,
                      outline: 'none',
                    }}
                  />
                )}
              </div>
            </div>

            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
              <button
                type="button"
                onClick={() => {
                  handleRemoveFilter(editingFilterIdx);
                  setEditingFilterIdx(null);
                }}
                className="btn-secondary"
                style={{
                  padding: '0.45rem 0.85rem',
                  fontSize: '0.78rem',
                  color: '#fb7185',
                  borderColor: 'rgba(251, 113, 133, 0.3)',
                }}
              >
                Remove Filter
              </button>

              <div style={{ display: 'flex', gap: '0.5rem' }}>
                <button
                  type="button"
                  onClick={() => setEditingFilterIdx(null)}
                  className="btn-secondary"
                  style={{ padding: '0.45rem 0.85rem', fontSize: '0.78rem' }}
                >
                  Cancel
                </button>
                <button
                  type="button"
                  onClick={handleSaveEditFilter}
                  className="btn-primary"
                  style={{
                    padding: '0.45rem 1.1rem',
                    fontSize: '0.78rem',
                    background: isGK ? '#10b981' : undefined,
                    borderColor: isGK ? '#10b981' : undefined,
                  }}
                >
                  Apply
                </button>
              </div>
            </div>
          </div>
        </div>
      )}

      {/* '+ ADD FILTER' CATALOG MODAL */}
      {showAddFilterModal && (
        <div
          style={{
            position: 'fixed',
            inset: 0,
            background: 'rgba(0, 0, 0, 0.75)',
            backdropFilter: 'blur(8px)',
            zIndex: 1000,
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            padding: '1.5rem',
          }}
          onClick={() => {
            setShowAddFilterModal(false);
            setCatalogSearch('');
          }}
        >
          <div
            className="glass-card"
            style={{
              width: '100%',
              maxWidth: '680px',
              maxHeight: '82vh',
              overflowY: 'auto',
              background: '#101522',
              border: '1px solid rgba(255, 255, 255, 0.15)',
              padding: '1.75rem',
            }}
            onClick={(e) => e.stopPropagation()}
          >
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '1.25rem' }}>
              <div>
                <h3 style={{ fontSize: '1.2rem', fontWeight: 800, color: '#fff' }}>
                  {isGK ? 'Add Goalkeeper Metric Filter' : 'Add Outfield Metric Filter'}
                </h3>
                <p style={{ fontSize: '0.78rem', color: 'var(--text-dim)' }}>
                  {isGK
                    ? 'Screen across shot stopping, sweeping mobility, rebound control, and distribution'
                    : 'Select from available outfield stats, performance metrics, and valuation indices'}
                </p>
              </div>
              <button
                type="button"
                onClick={() => {
                  setShowAddFilterModal(false);
                  setCatalogSearch('');
                }}
                style={{ color: 'var(--text-muted)', cursor: 'pointer', background: 'transparent', border: 'none' }}
              >
                <X size={20} />
              </button>
            </div>

            {/* Search Input in Add Filter Modal */}
            <div style={{ position: 'relative', marginBottom: '1.25rem' }}>
              <Search
                size={14}
                style={{
                  position: 'absolute',
                  left: '0.85rem',
                  top: '50%',
                  transform: 'translateY(-50%)',
                  color: 'var(--text-dim)',
                }}
              />
              <input
                type="text"
                placeholder="Search metrics (e.g. goals, passes, tackles, xG, save %, difficulty)..."
                value={catalogSearch}
                onChange={(e) => setCatalogSearch(e.target.value)}
                autoFocus
                style={{
                  width: '100%',
                  background: 'rgba(255, 255, 255, 0.05)',
                  border: '1px solid rgba(255, 255, 255, 0.15)',
                  borderRadius: '8px',
                  padding: '0.6rem 0.85rem 0.6rem 2.4rem',
                  color: '#fff',
                  fontSize: '0.85rem',
                  outline: 'none',
                }}
              />
              {catalogSearch && (
                <button
                  type="button"
                  onClick={() => setCatalogSearch('')}
                  style={{
                    position: 'absolute',
                    right: '0.75rem',
                    top: '50%',
                    transform: 'translateY(-50%)',
                    background: 'transparent',
                    border: 'none',
                    color: 'var(--text-dim)',
                    cursor: 'pointer',
                  }}
                >
                  <X size={14} />
                </button>
              )}
            </div>

            <div style={{ display: 'flex', flexDirection: 'column', gap: '1.25rem' }}>
              {(() => {
                const filtered = metricCatalog.filter((m) => {
                  if (!catalogSearch.trim()) return true;
                  const q = catalogSearch.toLowerCase().trim();
                  return (
                    m.label.toLowerCase().includes(q) ||
                    m.field.toLowerCase().includes(q) ||
                    m.category.toLowerCase().includes(q)
                  );
                });

                const categories = Array.from(new Set(filtered.map((m) => m.category)));

                if (categories.length === 0) {
                  return (
                    <div style={{ textAlign: 'center', padding: '2.5rem', color: 'var(--text-dim)', fontSize: '0.85rem' }}>
                      No metrics match &ldquo;{catalogSearch}&rdquo;. Try another search term.
                    </div>
                  );
                }

                return categories.map((category) => {
                  const catMetrics = filtered.filter((m) => m.category === category);
                  return (
                    <div key={category}>
                      <div
                        style={{
                          fontSize: '0.72rem',
                          fontWeight: 700,
                          color: 'var(--text-dim)',
                          textTransform: 'uppercase',
                          marginBottom: '0.5rem',
                          letterSpacing: '0.05em',
                          display: 'flex',
                          alignItems: 'center',
                          justifyContent: 'space-between',
                        }}
                      >
                        <span>{category}</span>
                        <span style={{ fontSize: '0.65rem', color: 'rgba(255,255,255,0.3)' }}>
                          {catMetrics.length} metrics
                        </span>
                      </div>
                      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fill, minmax(185px, 1fr))', gap: '0.5rem' }}>
                        {catMetrics.map((m) => {
                          const isAlreadyAdded = activeFilters.some((f) => f.field === m.field);
                          return (
                            <button
                              key={m.field}
                              type="button"
                              onClick={() => {
                                handleAddFilter(m);
                                setCatalogSearch('');
                              }}
                              disabled={isAlreadyAdded}
                              style={{
                                display: 'flex',
                                alignItems: 'center',
                                justifyContent: 'space-between',
                                padding: '0.55rem 0.75rem',
                                borderRadius: '6px',
                                background: isAlreadyAdded ? 'rgba(255, 255, 255, 0.02)' : 'rgba(255, 255, 255, 0.05)',
                                border: isAlreadyAdded ? '1px solid rgba(255, 255, 255, 0.04)' : '1px solid var(--border-subtle)',
                                color: isAlreadyAdded ? 'var(--text-dim)' : '#fff',
                                fontSize: '0.78rem',
                                fontWeight: 500,
                                textAlign: 'left',
                                cursor: isAlreadyAdded ? 'not-allowed' : 'pointer',
                                transition: 'all 0.15s ease',
                                gap: '0.4rem',
                              }}
                            >
                              <span style={{ flex: 1, whiteSpace: 'nowrap', overflow: 'hidden', textOverflow: 'ellipsis' }}>
                                {m.label}
                              </span>
                              {m.unit && (
                                <span
                                  style={{
                                    fontSize: '0.62rem',
                                    padding: '1px 4px',
                                    borderRadius: '3px',
                                    background: 'rgba(255, 255, 255, 0.08)',
                                    color: 'var(--text-dim)',
                                    fontWeight: 600,
                                  }}
                                >
                                  {m.unit}
                                </span>
                              )}
                              <Plus size={12} color={isAlreadyAdded ? 'rgba(255,255,255,0.1)' : 'var(--text-dim)'} />
                            </button>
                          );
                        })}
                      </div>
                    </div>
                  );
                });
              })()}
            </div>
          </div>
        </div>
      )}

      {/* 3. VIEW TABS ROW (Overview, Attacking / Shot Stopping, Creation / Handling, etc.) */}
      <div
        style={{
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          flexWrap: 'wrap',
          gap: '0.75rem',
          borderBottom: '1px solid rgba(255, 255, 255, 0.08)',
          paddingBottom: '0.5rem',
        }}
      >
        <div style={{ display: 'flex', alignItems: 'center', gap: '0.35rem', overflowX: 'auto' }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: '0.35rem', color: 'var(--text-dim)', fontSize: '0.78rem', paddingRight: '0.5rem' }}>
            <TableIcon size={14} />
            <span>View:</span>
          </div>
          {viewTabs.map((tab) => (
            <button
              key={tab}
              onClick={() => setActiveTab(tab)}
              style={{
                padding: '0.35rem 0.75rem',
                borderRadius: '6px',
                fontSize: '0.8rem',
                fontWeight: 600,
                color: activeTab === tab ? '#fff' : 'var(--text-muted)',
                background: activeTab === tab ? (isGK ? 'rgba(16, 185, 129, 0.2)' : 'rgba(6, 182, 212, 0.2)') : 'transparent',
                border: activeTab === tab ? `1px solid ${isGK ? '#10b981' : '#06b6d4'}` : '1px solid transparent',
                transition: 'all 0.15s ease',
                cursor: 'pointer',
              }}
            >
              {tab}
            </button>
          ))}
        </div>

        <div style={{ display: 'flex', alignItems: 'center', gap: '1rem', fontSize: '0.8rem', color: 'var(--text-dim)' }}>
          <span>
            Screened:{' '}
            <strong style={{ color: isGK ? '#34d399' : '#38bdf8' }} className="mono-number">
              {totalCount.toLocaleString()}
            </strong>{' '}
            {isGK ? 'goalkeepers' : 'outfield players'}
          </span>
          <select
            value={pageSize}
            onChange={(e) => {
              setPageSize(Number(e.target.value));
              setPage(1);
            }}
            style={{
              background: 'transparent',
              border: '1px solid var(--border-subtle)',
              borderRadius: '4px',
              color: 'var(--text-muted)',
              fontSize: '0.75rem',
              padding: '0.2rem 0.4rem',
            }}
          >
            <option value="25" style={{ background: '#131722' }}>25 rows</option>
            <option value="50" style={{ background: '#131722' }}>50 rows</option>
            <option value="100" style={{ background: '#131722' }}>100 rows</option>
          </select>
        </div>
      </div>

      {/* 4. DENSE DATA GRID (TradingView Style with Goalkeeper & Outfield support) */}
      <div className="fbref-table-container">
        <table className="fbref-table" id="screener-results-grid">
          <thead>
            <tr>
              {renderSortTh('player_name', isGK ? 'Goalkeeper' : 'Player', 'left', '160px')}
              <th>Position</th>
              <th>Club</th>
              {renderSortTh('age', 'Age')}
              {renderSortTh('minutes_played', 'Mins')}

              {/* ================= GOALKEEPER COLUMNS ================= */}
              {isGK && activeTab === 'Overview' && (
                <>
                  {renderSortTh('transfer_value_m', 'Value')}
                  {renderSortTh('wage_per_week_k', 'Wage')}
                  {renderSortTh('xgp_per_shot_shrunk', 'xGP/Shot (Shrunk)')}
                  {renderSortTh('xgp_per_season', 'xGP / Season')}
                  {renderSortTh('saves_percentage', 'Save %')}
                  {renderSortTh('parry_rate', 'Parry Rate')}
                  {renderSortTh('sweeper_actions_per90', 'Sweeper Act/90')}
                  {renderSortTh('sample_reliability', 'Reliability')}
                </>
              )}

              {isGK && activeTab === 'Shot Stopping' && (
                <>
                  {renderSortTh('shots_faced_per90', 'Shots/90')}
                  {renderSortTh('shot_difficulty', 'Shot Diff')}
                  {renderSortTh('xgp_per_shot', 'xGP/Shot')}
                  {renderSortTh('xgp_per_shot_shrunk', 'xGP/Shot (Shrunk)')}
                  {renderSortTh('goals_vs_xgot_ratio', 'Goals/xGOT')}
                  {renderSortTh('xgp_per_season', 'xGP / Season')}
                  {renderSortTh('saves_percentage', 'Save %')}
                  {renderSortTh('goals_conceded_per90', 'GA/90')}
                </>
              )}

              {isGK && activeTab === 'Handling & Sweeping' && (
                <>
                  {renderSortTh('parry_rate', 'Parry Rate')}
                  {renderSortTh('hold_rate_pct', 'Hold %')}
                  {renderSortTh('hold_rate_over_expected', 'Hold Over Exp')}
                  {renderSortTh('sweeper_actions_per90', 'Sweeper Act/90')}
                  {renderSortTh('sweeper_share', 'Sweeper Share')}
                  {renderSortTh('clearances_per90', 'Clr/90')}
                  {renderSortTh('errors_leading_to_goal_per90', 'Errors/90')}
                </>
              )}

              {isGK && activeTab === 'Distribution' && (
                <>
                  {renderSortTh('passes_attempted_per90', 'Pass Att/90')}
                  {renderSortTh('pass_accuracy', 'Pass Acc %')}
                  {renderSortTh('completed_passes_per90', 'Comp Pass/90')}
                  {renderSortTh('giveaways_per90', 'Giveaways/90')}
                </>
              )}

              {/* ================= OUTFIELD COLUMNS ================= */}
              {!isGK && activeTab === 'Overview' && (
                <>
                  {renderSortTh('transfer_value_m', 'Value')}
                  {renderSortTh('wage_per_week_k', 'Wage')}
                  {renderSortTh('npxg_plus_xa_per90', 'NP-xG+xA/90')}
                  {renderSortTh('progressive_passes_per90', 'PrPass/90')}
                  {renderSortTh('defensive_actions_per90', 'DefAct/90')}
                  {renderSortTh('cost_per_xgi', 'Cost/xGI')}
                  {renderSortTh('value_gap', 'Value Gap')}
                </>
              )}

              {!isGK && activeTab === 'Attacking' && (
                <>
                  {renderSortTh('goals_per90', 'Goals/90')}
                  {renderSortTh('xGoals_per90', 'xG/90')}
                  {renderSortTh('non_penalty_xGoals_per90', 'NP-xG/90')}
                  {renderSortTh('goals_minus_xg_per90', 'Goals-xG (Shrunk)')}
                  {renderSortTh('goal_threat_share', 'Threat Share')}
                  {renderSortTh('shots_per90', 'Shots/90')}
                  {renderSortTh('xGoals_per_shot', 'xG/Shot')}
                  {renderSortTh('npxg_per_shot', 'NP-xG/Shot')}
                  {renderSortTh('box_presence_proxy', 'Box Presence')}
                  {renderSortTh('shot_on_target_rate', 'SoT %')}
                  {renderSortTh('conversion_rate', 'Conv %')}
                  {renderSortTh('shots_outside_box_ratio', 'Out-Box %')}
                  {renderSortTh('long_range_goal_share', 'Long Goal %')}
                </>
              )}

              {!isGK && activeTab === 'Creation' && (
                <>
                  {renderSortTh('assists_per90', 'Assists/90')}
                  {renderSortTh('xAssists_per90', 'xA/90')}
                  {renderSortTh('assist_luck_shrunk', 'Assist Luck')}
                  {renderSortTh('chances_created_per90', 'Chances/90')}
                  {renderSortTh('open_play_key_passes_per90', 'OP KeyPass/90')}
                  {renderSortTh('chance_creation_per_pass_pct', 'Create/Pass %')}
                  {renderSortTh('xa_per_op_kp', 'xA/OP-KP')}
                  {renderSortTh('assists_per_op_kp', 'A/OP-KP')}
                  {renderSortTh('progressive_passes_per90', 'PrPass/90')}
                  {renderSortTh('progressive_actions_per90', 'PrActions/90')}
                  {renderSortTh('completed_passes_per90', 'CompPass/90')}
                  {renderSortTh('passes_attempted_per90', 'PassAtt/90')}
                  {renderSortTh('pass_accuracy', 'Pass %')}
                </>
              )}

              {!isGK && activeTab === 'Crossing & Retention' && (
                <>
                  {renderSortTh('crosses_attempted_per90', 'Cross Att/90')}
                  {renderSortTh('cross_accuracy', 'Cross %')}
                  {renderSortTh('completed_crosses_per90', 'Comp Cross/90')}
                  {renderSortTh('open_play_crosses_attempted_per90', 'OP Cross Att/90')}
                  {renderSortTh('open_play_cross_accuracy', 'OP Cross %')}
                  {renderSortTh('open_play_completed_crosses_per90', 'OP Cross/90')}
                  {renderSortTh('crosses_share_of_creation', 'Cross Share')}
                  {renderSortTh('prog_rate_per_pass', 'Prog Rate %')}
                  {renderSortTh('progressive_share_of_actions', 'Prog Share')}
                  {renderSortTh('dribbles_made_per90', 'Dribbles/90')}
                  {renderSortTh('turnover_rate', 'Turnover %')}
                  {renderSortTh('net_ball_security', 'Net Security')}
                  {renderSortTh('possession_won_per90', 'Poss Won/90')}
                  {renderSortTh('possession_lost_per90', 'Poss Lost/90')}
                  {renderSortTh('possession_differential', 'Poss Diff/90')}
                </>
              )}

              {!isGK && activeTab === 'Defending' && (
                <>
                  {renderSortTh('defensive_actions_per90', 'DefAct/90')}
                  {renderSortTh('non_clearance_def_actions_per90', 'Non-Clr DefAct')}
                  {renderSortTh('reactive_vs_positional', 'React/Pos')}
                  {renderSortTh('duels_won_per90', 'Duels Won/90')}
                  {renderSortTh('tackles_attempted_per90', 'Tck Att/90')}
                  {renderSortTh('tackle_accuracy', 'Tck %')}
                  {renderSortTh('key_tackles_per90', 'Key Tck/90')}
                  {renderSortTh('interceptions_per90', 'Int/90')}
                  {renderSortTh('blocks_per90', 'Blocks/90')}
                  {renderSortTh('shots_blocked_per90', 'Shots Blk/90')}
                  {renderSortTh('clearances_per90', 'Clr/90')}
                  {renderSortTh('clearance_per_aerial', 'Clr/Aerial')}
                  {renderSortTh('mistakes_leading_to_goals_per90', 'Errors/90')}
                </>
              )}

              {!isGK && activeTab === 'Pressing & Discipline' && (
                <>
                  {renderSortTh('pressures_attempted_per90', 'Press Att/90')}
                  {renderSortTh('pressures_completed_per90', 'Press Comp/90')}
                  {renderSortTh('pressure_accuracy', 'Press Acc %')}
                  {renderSortTh('high_press_load', 'Press Load')}
                  {renderSortTh('fouls_made_per90', 'Fouls Made/90')}
                  {renderSortTh('fouls_against_per90', 'Fouls Drawn/90')}
                  {renderSortTh('fouls_won_net', 'Net Fouls/90')}
                  {renderSortTh('yellow_cards_per90', 'Yellows/90')}
                  {renderSortTh('red_cards_per90', 'Reds/90')}
                  {renderSortTh('discipline_index', 'Disc Index')}
                  {renderSortTh('cards_per_foul', 'Cards/Foul')}
                  {renderSortTh('foul_per_duel', 'Fouls/Duel')}
                  {renderSortTh('foul_per_tackle', 'Fouls/Tackle')}
                </>
              )}

              {!isGK && activeTab === 'Physical' && (
                <>
                  {renderSortTh('headers_attempted_per90', 'Hdr Att/90')}
                  {renderSortTh('aerial_duels_won_per90', 'Aerial Won/90')}
                  {renderSortTh('heading_accuracy', 'Hdr %')}
                  {renderSortTh('key_headers_per90', 'Key Hdr/90')}
                  {renderSortTh('sprints_per90', 'Sprints/90')}
                  {renderSortTh('sprints_per_km', 'Sprints/km')}
                  {renderSortTh('distance_covered_km_per90', 'Dist km/90')}
                </>
              )}

              {!isGK && activeTab === 'League-Adj & Context' && (
                <>
                  {renderSortTh('league_difficulty_coef', 'League Coef')}
                  {renderSortTh('goals_per90_adj', 'Adj Goals/90')}
                  {renderSortTh('xGoals_per90_adj', 'Adj xG/90')}
                  {renderSortTh('non_penalty_xGoals_per90_adj', 'Adj NP-xG/90')}
                  {renderSortTh('xAssists_per90_adj', 'Adj xA/90')}
                  {renderSortTh('npxg_plus_xa_per90_adj', 'Adj NP-xGI/90')}
                  {renderSortTh('on_pitch_goal_diff_per90', 'On-Pitch GD/90')}
                  {renderSortTh('on_pitch_gd_shrunk', 'Shrunk GD/90')}
                  {renderSortTh('contracted', 'Contracted')}
                </>
              )}

              {activeTab === 'Valuation' && (
                <>
                  {renderSortTh('transfer_value_m', 'Transfer Val')}
                  {renderSortTh('wage_per_week_k', 'Wage/Wk')}
                  {!isGK && renderSortTh('cost_per_xgi', 'Cost/xGI')}
                  {!isGK && renderSortTh('xgi_per_cost_m', 'xGI / £M')}
                  {renderSortTh('value_gap', 'Value Gap')}
                  {renderSortTh('league_difficulty_coef', 'League Coef')}
                  {!isGK && renderSortTh('contracted', 'Contracted')}
                </>
              )}

              <th style={{ textAlign: 'center', width: '120px' }}>Action</th>
            </tr>
          </thead>
          <tbody>
            {loading ? (
              <tr>
                <td colSpan={14} style={{ textAlign: 'center', padding: '3.5rem', color: 'var(--text-dim)' }}>
                  Screening warehouse {isGK ? 'goalkeepers' : 'outfield players'}...
                </td>
              </tr>
            ) : players.length === 0 ? (
              <tr>
                <td colSpan={14} style={{ textAlign: 'center', padding: '3.5rem', color: 'var(--text-dim)' }}>
                  No {isGK ? 'goalkeepers' : 'players'} matched the screener criteria. Try relaxing your filters.
                </td>
              </tr>
            ) : (
              players.map((p) => (
                <tr key={p.player_key}>
                  <td>
                    <Link
                      href={`/player/${p.player_key}`}
                      style={{ fontWeight: 600, color: '#fff', display: 'flex', alignItems: 'center', gap: '0.45rem', flexWrap: 'wrap' }}
                    >
                      <span>{p.player_name}</span>
                      {p.is_own_squad === 1 && (
                        <span className="badge badge-own-squad" style={{ fontSize: '0.62rem' }}>
                          SQUAD
                        </span>
                      )}
                      {p.data_freshness === 'Stale' && (
                        <span
                          title="Stats are unchanged from the previous season (unrefreshed scouting report)"
                          style={{
                            fontSize: '0.6rem',
                            fontWeight: 700,
                            letterSpacing: '0.03em',
                            padding: '1px 5px',
                            borderRadius: '4px',
                            background: 'rgba(245, 158, 11, 0.15)',
                            color: '#fbbf24',
                            border: '1px solid rgba(245, 158, 11, 0.35)',
                            display: 'inline-flex',
                            alignItems: 'center',
                            gap: '3px',
                          }}
                        >
                          <span style={{ fontSize: '0.65rem' }}>⚠️</span> UNCHANGED
                        </span>
                      )}
                      {p.data_freshness === 'New' && (
                        <span
                          title="First season recorded in the warehouse"
                          style={{
                            fontSize: '0.6rem',
                            fontWeight: 700,
                            letterSpacing: '0.03em',
                            padding: '1px 5px',
                            borderRadius: '4px',
                            background: 'rgba(56, 189, 248, 0.15)',
                            color: '#38bdf8',
                            border: '1px solid rgba(56, 189, 248, 0.3)',
                          }}
                        >
                          NEW
                        </span>
                      )}
                    </Link>
                  </td>
                  <td>
                    <span className="badge badge-position">{p.position}</span>
                  </td>
                  <td>
                    <div style={{ color: '#cbd5e1', fontSize: '0.82rem' }}>{p.club_name}</div>
                    <div style={{ fontSize: '0.68rem', color: 'var(--text-dim)', display: 'flex', alignItems: 'center', gap: '0.35rem', marginTop: '2px' }}>
                      <span>{p.league}</span>
                      {p.league_difficulty_coef !== undefined && p.league_difficulty_coef !== null && (
                        <span
                          title={`League Difficulty Coefficient: ${p.league_difficulty_coef}x`}
                          style={{
                            fontSize: '0.62rem',
                            padding: '0 4px',
                            borderRadius: '3px',
                            background: p.league_difficulty_coef >= 0.9 ? 'rgba(52, 211, 153, 0.15)' : 'rgba(255, 255, 255, 0.08)',
                            color: p.league_difficulty_coef >= 0.9 ? '#34d399' : '#94a3b8',
                            fontWeight: 600,
                          }}
                        >
                          {p.league_difficulty_coef}x
                        </span>
                      )}
                    </div>
                  </td>
                  <td style={getTdSortStyle('age')} className="mono-number">{p.age}</td>
                  <td style={getTdSortStyle('minutes_played')} className="mono-number">{p.minutes_played?.toLocaleString()}</td>

                  {/* ================= GK DATA CELLS ================= */}
                  {isGK && activeTab === 'Overview' && (
                    <>
                      <td style={getTdSortStyle('transfer_value_m', '#38bdf8')} className="mono-number">
                        {p.transfer_value_m ? `£${p.transfer_value_m}M` : '-'}
                      </td>
                      <td style={getTdSortStyle('wage_per_week_k')} className="mono-number">
                        {p.wage_per_week_k ? `£${p.wage_per_week_k}k` : '-'}
                      </td>
                      <td
                        style={getTdSortStyle(
                          'xgp_per_shot_shrunk',
                          (p.xgp_per_shot_shrunk || 0) >= 0.02 ? '#34d399' : (p.xgp_per_shot_shrunk || 0) > 0 ? '#fbbf24' : '#fb7185'
                        )}
                        className="mono-number"
                      >
                        {p.xgp_per_shot_shrunk !== undefined ? (p.xgp_per_shot_shrunk > 0 ? `+${p.xgp_per_shot_shrunk.toFixed(3)}` : p.xgp_per_shot_shrunk.toFixed(3)) : '-'}
                      </td>
                      <td
                        style={getTdSortStyle(
                          'xgp_per_season',
                          (p.xgp_per_season || 0) >= 4.0 ? '#38bdf8' : (p.xgp_per_season || 0) >= 0 ? '#cbd5e1' : '#fb7185'
                        )}
                        className="mono-number"
                      >
                        {p.xgp_per_season !== undefined ? (p.xgp_per_season > 0 ? `+${p.xgp_per_season.toFixed(1)}` : p.xgp_per_season.toFixed(1)) : '-'}
                      </td>
                      <td style={getTdSortStyle('saves_percentage', '#fbbf24')} className="mono-number">
                        {p.saves_percentage ? `${Math.round(p.saves_percentage * 100)}%` : '-'}
                      </td>
                      <td
                        style={getTdSortStyle(
                          'parry_rate',
                          (p.parry_rate || 0) <= 0.60 ? '#34d399' : (p.parry_rate || 0) <= 0.72 ? '#fbbf24' : '#fb7185'
                        )}
                        className="mono-number"
                      >
                        {p.parry_rate !== undefined ? `${(p.parry_rate * 100).toFixed(0)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('sweeper_actions_per90', '#a78bfa')} className="mono-number">
                        {p.sweeper_actions_per90 ? p.sweeper_actions_per90.toFixed(2) : '-'}
                      </td>
                      <td
                        style={getTdSortStyle(
                          'sample_reliability',
                          (p.sample_reliability || 0) >= 0.35 ? '#34d399' : '#94a3b8'
                        )}
                        className="mono-number"
                      >
                        {p.sample_reliability !== undefined ? `${(p.sample_reliability * 100).toFixed(0)}%` : '-'}
                      </td>
                    </>
                  )}

                  {isGK && activeTab === 'Shot Stopping' && (
                    <>
                      <td style={getTdSortStyle('shots_faced_per90')} className="mono-number">{p.shots_faced_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('shot_difficulty', '#fbbf24')} className="mono-number">
                        {p.shot_difficulty ? p.shot_difficulty.toFixed(3) : '-'}
                      </td>
                      <td
                        style={getTdSortStyle(
                          'xgp_per_shot',
                          (p.xgp_per_shot || 0) > 0 ? '#34d399' : '#fb7185'
                        )}
                        className="mono-number"
                      >
                        {p.xgp_per_shot !== undefined ? (p.xgp_per_shot > 0 ? `+${p.xgp_per_shot.toFixed(3)}` : p.xgp_per_shot.toFixed(3)) : '-'}
                      </td>
                      <td
                        style={getTdSortStyle(
                          'xgp_per_shot_shrunk',
                          (p.xgp_per_shot_shrunk || 0) >= 0.02 ? '#34d399' : (p.xgp_per_shot_shrunk || 0) > 0 ? '#fbbf24' : '#fb7185'
                        )}
                        className="mono-number"
                      >
                        {p.xgp_per_shot_shrunk !== undefined ? (p.xgp_per_shot_shrunk > 0 ? `+${p.xgp_per_shot_shrunk.toFixed(3)}` : p.xgp_per_shot_shrunk.toFixed(3)) : '-'}
                      </td>
                      <td
                        style={getTdSortStyle(
                          'goals_vs_xgot_ratio',
                          (p.goals_vs_xgot_ratio || 0) < 0.90 ? '#38bdf8' : (p.goals_vs_xgot_ratio || 0) <= 1.05 ? '#fbbf24' : '#fb7185'
                        )}
                        className="mono-number"
                      >
                        {p.goals_vs_xgot_ratio ? p.goals_vs_xgot_ratio.toFixed(2) : '-'}
                      </td>
                      <td style={getTdSortStyle('xgp_per_season')} className="mono-number">
                        {p.xgp_per_season !== undefined ? (p.xgp_per_season > 0 ? `+${p.xgp_per_season.toFixed(1)}` : p.xgp_per_season.toFixed(1)) : '-'}
                      </td>
                      <td style={getTdSortStyle('saves_percentage', '#fbbf24')} className="mono-number">
                        {p.saves_percentage ? `${Math.round(p.saves_percentage * 100)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('goals_conceded_per90')} className="mono-number">{p.goals_conceded_per90?.toFixed(2) || '0.00'}</td>
                    </>
                  )}

                  {isGK && activeTab === 'Handling & Sweeping' && (
                    <>
                      <td
                        style={getTdSortStyle(
                          'parry_rate',
                          (p.parry_rate || 0) <= 0.60 ? '#34d399' : (p.parry_rate || 0) <= 0.72 ? '#fbbf24' : '#fb7185'
                        )}
                        className="mono-number"
                      >
                        {p.parry_rate !== undefined ? `${(p.parry_rate * 100).toFixed(0)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('hold_rate_pct')} className="mono-number">
                        {p.hold_rate_pct ? `${p.hold_rate_pct.toFixed(1)}%` : '-'}
                      </td>
                      <td
                        style={getTdSortStyle(
                          'hold_rate_over_expected',
                          (p.hold_rate_over_expected || 0) > 0 ? '#34d399' : '#fb7185'
                        )}
                        className="mono-number"
                      >
                        {p.hold_rate_over_expected !== undefined ? (p.hold_rate_over_expected > 0 ? `+${p.hold_rate_over_expected.toFixed(3)}` : p.hold_rate_over_expected.toFixed(3)) : '-'}
                      </td>
                      <td style={getTdSortStyle('sweeper_actions_per90', '#34d399')} className="mono-number">
                        {p.sweeper_actions_per90 ? p.sweeper_actions_per90.toFixed(2) : '-'}
                      </td>
                      <td style={getTdSortStyle('sweeper_share')} className="mono-number">
                        {p.sweeper_share !== undefined ? `${(p.sweeper_share * 100).toFixed(0)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('clearances_per90')} className="mono-number">{p.clearances_per90?.toFixed(2) || '0.00'}</td>
                      <td
                        style={getTdSortStyle(
                          'errors_leading_to_goal_per90',
                          (p.errors_leading_to_goal_per90 || 0) > 0 ? '#fb7185' : 'var(--text-dim)'
                        )}
                        className="mono-number"
                      >
                        {p.errors_leading_to_goal_per90?.toFixed(2) || '0.00'}
                      </td>
                    </>
                  )}

                  {isGK && activeTab === 'Distribution' && (
                    <>
                      <td style={getTdSortStyle('passes_attempted_per90')} className="mono-number">{p.passes_attempted_per90?.toFixed(1) || '0.0'}</td>
                      <td style={getTdSortStyle('pass_accuracy', '#38bdf8')} className="mono-number">
                        {p.pass_accuracy ? `${Math.round(p.pass_accuracy * 100)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('completed_passes_per90', '#34d399')} className="mono-number">
                        {p.completed_passes_per90 ? p.completed_passes_per90.toFixed(1) : '-'}
                      </td>
                      <td style={getTdSortStyle('giveaways_per90', '#fb7185')} className="mono-number">
                        {p.giveaways_per90 ? p.giveaways_per90.toFixed(1) : '-'}
                      </td>
                    </>
                  )}

                  {/* ================= OUTFIELD DATA CELLS ================= */}
                  {!isGK && activeTab === 'Overview' && (
                    <>
                      <td style={getTdSortStyle('transfer_value_m', '#38bdf8')} className="mono-number">
                        {p.transfer_value_m ? `£${p.transfer_value_m}M` : '-'}
                      </td>
                      <td style={getTdSortStyle('wage_per_week_k')} className="mono-number">
                        {p.wage_per_week_k ? `£${p.wage_per_week_k}k` : '-'}
                      </td>
                      <td
                        style={getTdSortStyle(
                          'npxg_plus_xa_per90',
                          (p.npxg_plus_xa_per90 || 0) >= 0.5 ? '#34d399' : (p.npxg_plus_xa_per90 || 0) >= 0.35 ? '#fbbf24' : '#fff'
                        )}
                        className="mono-number"
                      >
                        {p.npxg_plus_xa_per90?.toFixed(2) || '0.00'}
                      </td>
                      <td style={getTdSortStyle('progressive_passes_per90')} className="mono-number">{p.progressive_passes_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('defensive_actions_per90')} className="mono-number">{p.defensive_actions_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('cost_per_xgi', '#34d399')} className="mono-number">
                        {p.cost_per_xgi ? `£${(p.cost_per_xgi / 1000).toFixed(1)}k` : '-'}
                      </td>
                      <td
                        style={getTdSortStyle(
                          'value_gap',
                          (p.value_gap || 0) >= 40 ? '#34d399' : (p.value_gap || 0) > 0 ? '#fbbf24' : '#fb7185'
                        )}
                        className="mono-number"
                      >
                        {p.value_gap !== undefined && p.value_gap !== null ? (p.value_gap > 0 ? `+${p.value_gap.toFixed(1)}` : p.value_gap.toFixed(1)) : '-'}
                      </td>
                    </>
                  )}

                  {!isGK && activeTab === 'Attacking' && (
                    <>
                      <td style={getTdSortStyle('goals_per90')} className="mono-number">{p.goals_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('xGoals_per90')} className="mono-number">{p.xGoals_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('non_penalty_xGoals_per90', '#fbbf24')} className="mono-number">
                        {p.non_penalty_xGoals_per90?.toFixed(2) || '0.00'}
                      </td>
                      <td
                        style={getTdSortStyle(
                          'goals_minus_xg_per90',
                          (p.goals_minus_xg_per90 || 0) > 0 ? '#34d399' : (p.goals_minus_xg_per90 || 0) < 0 ? '#fb7185' : 'var(--text-dim)'
                        )}
                        className="mono-number"
                      >
                        {p.goals_minus_xg_per90 !== undefined && p.goals_minus_xg_per90 !== null
                          ? (p.goals_minus_xg_per90 > 0 ? `+${p.goals_minus_xg_per90.toFixed(2)}` : p.goals_minus_xg_per90.toFixed(2))
                          : '0.00'}
                      </td>
                      <td style={getTdSortStyle('goal_threat_share')} className="mono-number">
                        {p.goal_threat_share !== undefined && p.goal_threat_share !== null ? `${Math.round(p.goal_threat_share * 100)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('shots_per90')} className="mono-number">{p.shots_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('xGoals_per_shot')} className="mono-number">{p.xGoals_per_shot?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('npxg_per_shot')} className="mono-number">{p.npxg_per_shot?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('box_presence_proxy', '#38bdf8')} className="mono-number">{p.box_presence_proxy?.toFixed(2) || '-'}</td>
                      <td style={getTdSortStyle('shot_on_target_rate')} className="mono-number">
                        {p.shot_on_target_rate !== undefined && p.shot_on_target_rate !== null ? `${Math.round(p.shot_on_target_rate * 100)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('conversion_rate')} className="mono-number">
                        {p.conversion_rate !== undefined && p.conversion_rate !== null ? `${Math.round(p.conversion_rate * 100)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('shots_outside_box_ratio')} className="mono-number">
                        {p.shots_outside_box_ratio !== undefined && p.shots_outside_box_ratio !== null ? `${Math.round(p.shots_outside_box_ratio * 100)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('long_range_goal_share')} className="mono-number">
                        {p.long_range_goal_share !== undefined && p.long_range_goal_share !== null ? `${Math.round(p.long_range_goal_share * 100)}%` : '-'}
                      </td>
                    </>
                  )}

                  {!isGK && activeTab === 'Creation' && (
                    <>
                      <td style={getTdSortStyle('assists_per90')} className="mono-number">{p.assists_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('xAssists_per90', '#38bdf8')} className="mono-number">
                        {(p.xAssists_per90 ?? p.xAssits_per90)?.toFixed(2) || '0.00'}
                      </td>
                      <td
                        style={getTdSortStyle(
                          'assist_luck_shrunk',
                          (p.assist_luck_shrunk || 0) >= 0 ? '#34d399' : '#fb7185'
                        )}
                        className="mono-number"
                      >
                        {p.assist_luck_shrunk !== undefined && p.assist_luck_shrunk !== null
                          ? (p.assist_luck_shrunk > 0 ? `+${p.assist_luck_shrunk.toFixed(2)}` : p.assist_luck_shrunk.toFixed(2))
                          : '-'}
                      </td>
                      <td style={getTdSortStyle('chances_created_per90')} className="mono-number">{p.chances_created_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('open_play_key_passes_per90')} className="mono-number">{p.open_play_key_passes_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('chance_creation_per_pass_pct')} className="mono-number">
                        {p.chance_creation_per_pass_pct !== undefined && p.chance_creation_per_pass_pct !== null ? `${p.chance_creation_per_pass_pct.toFixed(1)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('xa_per_op_kp')} className="mono-number">{p.xa_per_op_kp?.toFixed(2) || '-'}</td>
                      <td style={getTdSortStyle('assists_per_op_kp')} className="mono-number">{p.assists_per_op_kp?.toFixed(2) || '-'}</td>
                      <td style={getTdSortStyle('progressive_passes_per90')} className="mono-number">{p.progressive_passes_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('progressive_actions_per90', '#a78bfa')} className="mono-number">
                        {p.progressive_actions_per90?.toFixed(2) || p.progressive_passes_per90?.toFixed(2) || '0.00'}
                      </td>
                      <td style={getTdSortStyle('completed_passes_per90')} className="mono-number">{p.completed_passes_per90?.toFixed(1) || '0.0'}</td>
                      <td style={getTdSortStyle('passes_attempted_per90')} className="mono-number">{p.passes_attempted_per90?.toFixed(1) || '0.0'}</td>
                      <td style={getTdSortStyle('pass_accuracy')} className="mono-number">
                        {p.pass_accuracy !== undefined && p.pass_accuracy !== null ? `${Math.round(p.pass_accuracy * 100)}%` : '-'}
                      </td>
                    </>
                  )}

                  {!isGK && activeTab === 'Crossing & Retention' && (
                    <>
                      <td style={getTdSortStyle('crosses_attempted_per90')} className="mono-number">{p.crosses_attempted_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('cross_accuracy')} className="mono-number">
                        {p.cross_accuracy !== undefined && p.cross_accuracy !== null ? `${Math.round(p.cross_accuracy * 100)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('completed_crosses_per90', '#38bdf8')} className="mono-number">{p.completed_crosses_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('open_play_crosses_attempted_per90')} className="mono-number">{p.open_play_crosses_attempted_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('open_play_cross_accuracy')} className="mono-number">
                        {p.open_play_cross_accuracy !== undefined && p.open_play_cross_accuracy !== null ? `${Math.round(p.open_play_cross_accuracy * 100)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('open_play_completed_crosses_per90')} className="mono-number">{p.open_play_completed_crosses_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('crosses_share_of_creation')} className="mono-number">
                        {p.crosses_share_of_creation !== undefined && p.crosses_share_of_creation !== null ? `${Math.round(p.crosses_share_of_creation * 100)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('prog_rate_per_pass')} className="mono-number">
                        {p.prog_rate_per_pass !== undefined && p.prog_rate_per_pass !== null ? `${p.prog_rate_per_pass.toFixed(1)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('progressive_share_of_actions')} className="mono-number">
                        {p.progressive_share_of_actions !== undefined && p.progressive_share_of_actions !== null ? `${(p.progressive_share_of_actions * 100).toFixed(1)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('dribbles_made_per90')} className="mono-number">{p.dribbles_made_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('turnover_rate')} className="mono-number">
                        {p.turnover_rate !== undefined && p.turnover_rate !== null ? `${(p.turnover_rate * 100).toFixed(1)}%` : '-'}
                      </td>
                      <td
                        style={getTdSortStyle(
                          'net_ball_security',
                          (p.net_ball_security || 0) >= 0 ? '#34d399' : '#fb7185'
                        )}
                        className="mono-number"
                      >
                        {p.net_ball_security !== undefined && p.net_ball_security !== null
                          ? (p.net_ball_security > 0 ? `+${p.net_ball_security.toFixed(1)}` : p.net_ball_security.toFixed(1))
                          : '-'}
                      </td>
                      <td style={getTdSortStyle('possession_won_per90')} className="mono-number">{p.possession_won_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('possession_lost_per90')} className="mono-number">{p.possession_lost_per90?.toFixed(2) || '0.00'}</td>
                      <td
                        style={getTdSortStyle(
                          'possession_differential',
                          (p.possession_differential || 0) >= 0 ? '#34d399' : '#fb7185'
                        )}
                        className="mono-number"
                      >
                        {p.possession_differential !== undefined && p.possession_differential !== null
                          ? (p.possession_differential > 0 ? `+${p.possession_differential.toFixed(2)}` : p.possession_differential.toFixed(2))
                          : '-'}
                      </td>
                    </>
                  )}

                  {!isGK && activeTab === 'Defending' && (
                    <>
                      <td style={getTdSortStyle('defensive_actions_per90', '#fb7185')} className="mono-number">
                        {p.defensive_actions_per90?.toFixed(2) || '0.00'}
                      </td>
                      <td style={getTdSortStyle('non_clearance_def_actions_per90', '#f43f5e')} className="mono-number">
                        {p.non_clearance_def_actions_per90?.toFixed(2) || p.defensive_actions_per90?.toFixed(2) || '0.00'}
                      </td>
                      <td style={getTdSortStyle('reactive_vs_positional')} className="mono-number">
                        {p.reactive_vs_positional !== undefined && p.reactive_vs_positional !== null ? p.reactive_vs_positional.toFixed(2) : '-'}
                      </td>
                      <td style={getTdSortStyle('duels_won_per90', '#34d399')} className="mono-number">
                        {p.duels_won_per90?.toFixed(2) || '-'}
                      </td>
                      <td style={getTdSortStyle('tackles_attempted_per90')} className="mono-number">{p.tackles_attempted_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('tackle_accuracy')} className="mono-number">
                        {p.tackle_accuracy !== undefined && p.tackle_accuracy !== null ? `${Math.round(p.tackle_accuracy * 100)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('key_tackles_per90')} className="mono-number">{p.key_tackles_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('interceptions_per90')} className="mono-number">{p.interceptions_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('blocks_per90')} className="mono-number">{p.blocks_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('shots_blocked_per90')} className="mono-number">{p.shots_blocked_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('clearances_per90')} className="mono-number">{p.clearances_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('clearance_per_aerial')} className="mono-number">{p.clearance_per_aerial?.toFixed(2) || '-'}</td>
                      <td
                        style={getTdSortStyle(
                          'mistakes_leading_to_goals_per90',
                          (p.mistakes_leading_to_goals_per90 || 0) > 0 ? '#fb7185' : 'var(--text-dim)'
                        )}
                        className="mono-number"
                      >
                        {p.mistakes_leading_to_goals_per90?.toFixed(2) || '0.00'}
                      </td>
                    </>
                  )}

                  {!isGK && activeTab === 'Pressing & Discipline' && (
                    <>
                      <td style={getTdSortStyle('pressures_attempted_per90')} className="mono-number">{p.pressures_attempted_per90?.toFixed(1) || '-'}</td>
                      <td style={getTdSortStyle('pressures_completed_per90', '#38bdf8')} className="mono-number">{p.pressures_completed_per90?.toFixed(1) || '-'}</td>
                      <td style={getTdSortStyle('pressure_accuracy')} className="mono-number">
                        {p.pressure_accuracy ? `${Math.round(p.pressure_accuracy)}%` : (p.pressure_efficiency ? `${Math.round(p.pressure_efficiency * 100)}%` : '-')}
                      </td>
                      <td style={getTdSortStyle('high_press_load', '#f59e0b')} className="mono-number">
                        {p.high_press_load?.toFixed(1) || '-'}
                      </td>
                      <td style={getTdSortStyle('fouls_made_per90')} className="mono-number">{p.fouls_made_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('fouls_against_per90')} className="mono-number">{p.fouls_against_per90?.toFixed(2) || '0.00'}</td>
                      <td
                        style={getTdSortStyle(
                          'fouls_won_net',
                          (p.fouls_won_net || 0) > 0 ? '#34d399' : (p.fouls_won_net || 0) < 0 ? '#fb7185' : 'var(--text-dim)'
                        )}
                        className="mono-number"
                      >
                        {p.fouls_won_net !== undefined && p.fouls_won_net !== null
                          ? (p.fouls_won_net > 0 ? `+${p.fouls_won_net.toFixed(2)}` : p.fouls_won_net.toFixed(2))
                          : '-'}
                      </td>
                      <td style={getTdSortStyle('yellow_cards_per90', '#fbbf24')} className="mono-number">{p.yellow_cards_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('red_cards_per90', '#fb7185')} className="mono-number">{p.red_cards_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('discipline_index')} className="mono-number">{p.discipline_index?.toFixed(2) || '-'}</td>
                      <td style={getTdSortStyle('cards_per_foul')} className="mono-number">{p.cards_per_foul?.toFixed(2) || '-'}</td>
                      <td style={getTdSortStyle('foul_per_duel')} className="mono-number">{p.foul_per_duel?.toFixed(2) || '-'}</td>
                      <td style={getTdSortStyle('foul_per_tackle')} className="mono-number">{p.foul_per_tackle?.toFixed(2) || '-'}</td>
                    </>
                  )}

                  {!isGK && activeTab === 'Physical' && (
                    <>
                      <td style={getTdSortStyle('headers_attempted_per90')} className="mono-number">{p.headers_attempted_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('aerial_duels_won_per90', '#a78bfa')} className="mono-number">
                        {p.aerial_duels_won_per90?.toFixed(2) || '0.00'}
                      </td>
                      <td style={getTdSortStyle('heading_accuracy')} className="mono-number">
                        {p.heading_accuracy !== undefined && p.heading_accuracy !== null ? `${Math.round(p.heading_accuracy * 100)}%` : '-'}
                      </td>
                      <td style={getTdSortStyle('key_headers_per90')} className="mono-number">{p.key_headers_per90?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('sprints_per90')} className="mono-number">{p.sprints_per90?.toFixed(1) || '-'}</td>
                      <td style={getTdSortStyle('sprints_per_km', '#38bdf8')} className="mono-number">
                        {p.sprints_per_km?.toFixed(2) || '-'}
                      </td>
                      <td style={getTdSortStyle('distance_covered_km_per90')} className="mono-number">{p.distance_covered_km_per90?.toFixed(1) || '-'} km</td>
                    </>
                  )}

                  {!isGK && activeTab === 'League-Adj & Context' && (
                    <>
                      <td style={getTdSortStyle('league_difficulty_coef')} className="mono-number">{p.league_difficulty_coef}x</td>
                      <td style={getTdSortStyle('goals_per90_adj')} className="mono-number">{p.goals_per90_adj?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('xGoals_per90_adj')} className="mono-number">{p.xGoals_per90_adj?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('non_penalty_xGoals_per90_adj', '#fbbf24')} className="mono-number">{p.non_penalty_xGoals_per90_adj?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('xAssists_per90_adj', '#38bdf8')} className="mono-number">{p.xAssists_per90_adj?.toFixed(2) || '0.00'}</td>
                      <td style={getTdSortStyle('npxg_plus_xa_per90_adj', '#34d399')} className="mono-number">{p.npxg_plus_xa_per90_adj?.toFixed(2) || '0.00'}</td>
                      <td
                        style={getTdSortStyle(
                          'on_pitch_goal_diff_per90',
                          (p.on_pitch_goal_diff_per90 || 0) >= 0 ? '#34d399' : '#fb7185'
                        )}
                        className="mono-number"
                      >
                        {p.on_pitch_goal_diff_per90 !== undefined && p.on_pitch_goal_diff_per90 !== null
                          ? (p.on_pitch_goal_diff_per90 > 0 ? `+${p.on_pitch_goal_diff_per90.toFixed(2)}` : p.on_pitch_goal_diff_per90.toFixed(2))
                          : '-'}
                      </td>
                      <td
                        style={getTdSortStyle(
                          'on_pitch_gd_shrunk',
                          (p.on_pitch_gd_shrunk || 0) >= 0 ? '#34d399' : '#fb7185'
                        )}
                        className="mono-number"
                      >
                        {p.on_pitch_gd_shrunk !== undefined && p.on_pitch_gd_shrunk !== null
                          ? (p.on_pitch_gd_shrunk > 0 ? `+${p.on_pitch_gd_shrunk.toFixed(2)}` : p.on_pitch_gd_shrunk.toFixed(2))
                          : '-'}
                      </td>
                      <td style={getTdSortStyle('contracted')} className="mono-number">{p.contracted || '-'}</td>
                    </>
                  )}

                  {activeTab === 'Valuation' && (
                    <>
                      <td style={getTdSortStyle('transfer_value_m', '#38bdf8')} className="mono-number">
                        {p.transfer_value_m ? `£${p.transfer_value_m}M` : '-'}
                      </td>
                      <td style={getTdSortStyle('wage_per_week_k')} className="mono-number">
                        {p.wage_per_week_k ? `£${p.wage_per_week_k}k` : '-'}
                      </td>
                      {!isGK && (
                        <td style={getTdSortStyle('cost_per_xgi', '#34d399')} className="mono-number">
                          {p.cost_per_xgi ? `£${(p.cost_per_xgi).toFixed(1)}k` : '-'}
                        </td>
                      )}
                      {!isGK && (
                        <td style={getTdSortStyle('xgi_per_cost_m', '#fbbf24')} className="mono-number">
                          {p.xgi_per_cost_m?.toFixed(1) || '-'}
                        </td>
                      )}
                      <td
                        style={getTdSortStyle(
                          'value_gap',
                          (p.value_gap || 0) >= 40 ? '#34d399' : (p.value_gap || 0) > 0 ? '#fbbf24' : '#fb7185'
                        )}
                        className="mono-number"
                      >
                        {p.value_gap !== undefined ? (p.value_gap > 0 ? `+${p.value_gap.toFixed(1)}` : p.value_gap.toFixed(1)) : '-'}
                      </td>
                      <td style={getTdSortStyle('league_difficulty_coef')} className="mono-number">{p.league_difficulty_coef}x</td>
                      {!isGK && (
                        <td style={getTdSortStyle('contracted')} className="mono-number">{p.contracted || '-'}</td>
                      )}
                    </>
                  )}

                  <td style={{ textAlign: 'center' }}>
                    <div style={{ display: 'inline-flex', alignItems: 'center', gap: '0.35rem' }}>
                      <button
                        type="button"
                        onClick={() => {
                          const primaryVal = isGK
                            ? p.xGoals_prevented_per90 !== undefined
                              ? `xGP/90: ${p.xGoals_prevented_per90.toFixed(2)}`
                              : undefined
                            : p.npxg_plus_xa_per90 !== undefined
                              ? `NP-xGI/90: ${p.npxg_plus_xa_per90.toFixed(2)}`
                              : undefined;
                          toggleShortlist({
                            player_key: p.player_key,
                            player_name: p.player_name,
                            position: p.position,
                            club_name: p.club_name,
                            league: p.league,
                            age: p.age,
                            minutes_played: p.minutes_played,
                            transfer_value_m: p.transfer_value_m ?? undefined,
                            wage_per_week_k: p.wage_per_week_k ?? undefined,
                            primary_stat: primaryVal,
                            added_at: new Date().toISOString(),
                          });
                        }}
                        title={isShortlisted(p.player_key) ? 'Remove from Shortlist' : 'Add to Shortlist'}
                        style={{
                          padding: '0.28rem 0.42rem',
                          borderRadius: '6px',
                          border: isShortlisted(p.player_key)
                            ? '1px solid rgba(245, 158, 11, 0.55)'
                            : '1px solid rgba(255, 255, 255, 0.12)',
                          background: isShortlisted(p.player_key)
                            ? 'rgba(245, 158, 11, 0.16)'
                            : 'rgba(255, 255, 255, 0.04)',
                          color: isShortlisted(p.player_key) ? '#f59e0b' : 'var(--text-muted)',
                          cursor: 'pointer',
                          display: 'inline-flex',
                          alignItems: 'center',
                          justifyContent: 'center',
                        }}
                      >
                        <Star size={13} fill={isShortlisted(p.player_key) ? '#f59e0b' : 'none'} />
                      </button>
                      <Link
                        href={`/player/${p.player_key}`}
                        className="btn-primary"
                        style={{ padding: '0.25rem 0.55rem', fontSize: '0.72rem' }}
                      >
                        Dossier
                      </Link>
                    </div>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>

      {/* PAGINATION */}
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', padding: '0.5rem 0' }}>
        <div style={{ fontSize: '0.8rem', color: 'var(--text-dim)' }}>
          Showing page <span className="mono-number" style={{ color: '#fff' }}>{page}</span> of{' '}
          <span className="mono-number" style={{ color: '#fff' }}>{totalPages}</span> ({totalCount} {isGK ? 'goalkeepers' : 'players'})
        </div>

        <div style={{ display: 'flex', gap: '0.4rem' }}>
          <button
            onClick={() => setPage(Math.max(1, page - 1))}
            disabled={page === 1}
            className="btn-secondary"
            style={{ opacity: page === 1 ? 0.4 : 1, padding: '0.35rem 0.75rem', fontSize: '0.78rem' }}
          >
            Previous
          </button>
          <button
            onClick={() => setPage(Math.min(totalPages, page + 1))}
            disabled={page >= totalPages}
            className="btn-secondary"
            style={{ opacity: page >= totalPages ? 0.4 : 1, padding: '0.35rem 0.75rem', fontSize: '0.78rem' }}
          >
            Next
          </button>
        </div>
      </div>
    </div>
  );
}

export default function ScreenerPage() {
  return (
    <Suspense
      fallback={
        <div className="card" style={{ padding: '4rem', textAlign: 'center', color: 'var(--text-dim)' }}>
          <div style={{ width: '32px', height: '32px', border: '3px solid rgba(56, 189, 248, 0.2)', borderTopColor: '#38bdf8', borderRadius: '50%', animation: 'spin 0.8s linear infinite', margin: '0 auto 1rem auto' }} />
          Loading tactical screener terminal...
        </div>
      }
    >
      <ScreenerContent />
    </Suspense>
  );
}

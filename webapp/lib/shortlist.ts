'use client';

import { useSyncExternalStore, useCallback } from 'react';

export interface ShortlistedPlayer {
  player_key: number;
  player_name: string;
  position: string;
  club_name: string;
  league: string;
  age: number;
  minutes_played: number;
  transfer_value_m?: number;
  wage_per_week_k?: number;
  primary_stat?: string;
  primary_value?: string | number;
  notes?: string;
  tags?: string[];
  added_at: string;
}

const STORAGE_KEY = 'fm_analytics_shortlist_v1';
const EVENT_NAME = 'fm_shortlist_updated';
const EMPTY_SHORTLIST: ShortlistedPlayer[] = [];

// Cached snapshot so useSyncExternalStore receives a referentially stable array
// whenever the underlying localStorage string has not changed.
let cachedRaw: string | null = null;
let cachedList: ShortlistedPlayer[] = EMPTY_SHORTLIST;

function sanitizePlayer(raw: unknown): ShortlistedPlayer | null {
  if (!raw || typeof raw !== 'object') return null;
  const obj = raw as Record<string, unknown>;
  const playerKey = Number(obj.player_key);
  if (!Number.isFinite(playerKey) || playerKey <= 0) return null;

  const transferVal =
    obj.transfer_value_m === null || obj.transfer_value_m === undefined || obj.transfer_value_m === ''
      ? undefined
      : Number(obj.transfer_value_m);
  const wageVal =
    obj.wage_per_week_k === null || obj.wage_per_week_k === undefined || obj.wage_per_week_k === ''
      ? undefined
      : Number(obj.wage_per_week_k);

  return {
    player_key: playerKey,
    player_name: typeof obj.player_name === 'string' ? obj.player_name : `Player #${playerKey}`,
    position: typeof obj.position === 'string' ? obj.position : 'Unknown',
    club_name: typeof obj.club_name === 'string' ? obj.club_name : 'Unknown Club',
    league: typeof obj.league === 'string' ? obj.league : '',
    age: Number.isFinite(Number(obj.age)) ? Number(obj.age) : 0,
    minutes_played: Number.isFinite(Number(obj.minutes_played)) ? Number(obj.minutes_played) : 0,
    transfer_value_m: Number.isFinite(transferVal) ? transferVal : undefined,
    wage_per_week_k: Number.isFinite(wageVal) ? wageVal : undefined,
    primary_stat: typeof obj.primary_stat === 'string' ? obj.primary_stat : undefined,
    primary_value:
      typeof obj.primary_value === 'string' || typeof obj.primary_value === 'number'
        ? obj.primary_value
        : undefined,
    notes: typeof obj.notes === 'string' ? obj.notes : undefined,
    tags: Array.isArray(obj.tags) ? obj.tags.filter((t): t is string => typeof t === 'string') : undefined,
    added_at: typeof obj.added_at === 'string' ? obj.added_at : new Date().toISOString(),
  };
}

function readShortlistFromStorage(): ShortlistedPlayer[] {
  if (typeof window === 'undefined') return EMPTY_SHORTLIST;
  try {
    const raw = window.localStorage.getItem(STORAGE_KEY);
    if (raw === cachedRaw) {
      return cachedList;
    }
    if (!raw) {
      cachedRaw = null;
      cachedList = EMPTY_SHORTLIST;
      return EMPTY_SHORTLIST;
    }
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed)) {
      cachedRaw = raw;
      cachedList = EMPTY_SHORTLIST;
      return EMPTY_SHORTLIST;
    }
    const sanitized = parsed
      .map(sanitizePlayer)
      .filter((item): item is ShortlistedPlayer => item !== null);
    cachedRaw = raw;
    cachedList = sanitized;
    return sanitized;
  } catch (e) {
    console.error('Failed to read shortlist from localStorage', e);
    return EMPTY_SHORTLIST;
  }
}

function writeShortlistToStorage(list: ShortlistedPlayer[]): void {
  if (typeof window === 'undefined') return;
  try {
    const serialized = JSON.stringify(list);
    window.localStorage.setItem(STORAGE_KEY, serialized);
    cachedRaw = serialized;
    cachedList = list;
    window.dispatchEvent(new Event(EVENT_NAME));
  } catch (e) {
    console.error('Failed to persist shortlist to localStorage', e);
  }
}

export function getShortlist(): ShortlistedPlayer[] {
  return readShortlistFromStorage();
}

export function addToShortlist(player: ShortlistedPlayer): void {
  if (typeof window === 'undefined') return;
  const clean = sanitizePlayer(player);
  if (!clean) return;
  const list = getShortlist();
  if (!list.some((p) => p.player_key === clean.player_key)) {
    writeShortlistToStorage([...list, clean]);
  }
}

export function removeFromShortlist(player_key: number): void {
  if (typeof window === 'undefined') return;
  const key = Number(player_key);
  const list = getShortlist().filter((p) => p.player_key !== key);
  writeShortlistToStorage(list);
}

export function updateShortlistNotes(player_key: number, notes: string): void {
  if (typeof window === 'undefined') return;
  const key = Number(player_key);
  const trimmed = notes.trim();
  const list = getShortlist().map((p) =>
    p.player_key === key
      ? { ...p, notes: trimmed.length > 0 ? trimmed : undefined }
      : p
  );
  writeShortlistToStorage(list);
}

export function clearShortlist(): void {
  if (typeof window === 'undefined') return;
  writeShortlistToStorage([]);
}

export function toggleShortlist(player: ShortlistedPlayer): boolean {
  const current = isShortlisted(player.player_key);
  if (current) {
    removeFromShortlist(player.player_key);
    return false;
  } else {
    addToShortlist(player);
    return true;
  }
}

export function isShortlisted(player_key: number): boolean {
  if (typeof window === 'undefined') return false;
  const key = Number(player_key);
  return getShortlist().some((p) => p.player_key === key);
}

function subscribeShortlist(callback: () => void): () => void {
  if (typeof window === 'undefined') return () => {};
  const handleStorage = (e: StorageEvent) => {
    if (!e.key || e.key === STORAGE_KEY) {
      cachedRaw = null;
      callback();
    }
  };
  const handleCustom = () => callback();
  window.addEventListener(EVENT_NAME, handleCustom);
  window.addEventListener('storage', handleStorage);
  return () => {
    window.removeEventListener(EVENT_NAME, handleCustom);
    window.removeEventListener('storage', handleStorage);
  };
}

function getServerSnapshot(): ShortlistedPlayer[] {
  return EMPTY_SHORTLIST;
}

export function useShortlist() {
  const shortlist = useSyncExternalStore(
    subscribeShortlist,
    readShortlistFromStorage,
    getServerSnapshot
  );

  const checkShortlisted = useCallback(
    (key: number) => shortlist.some((p) => p.player_key === Number(key)),
    [shortlist]
  );

  return {
    shortlist,
    isShortlisted: checkShortlisted,
    add: addToShortlist,
    remove: removeFromShortlist,
    toggle: toggleShortlist,
    updateNotes: updateShortlistNotes,
    clear: clearShortlist,
  };
}

function csvEscape(val: string | number | undefined | null): string {
  const str = val === undefined || val === null ? '' : String(val);
  return `"${str.replace(/"/g, '""')}"`;
}

export function exportShortlistCSV(items?: ShortlistedPlayer[]): void {
  const list = items && items.length > 0 ? items : getShortlist();
  if (list.length === 0) return;

  const headers = [
    'Player Key',
    'Player Name',
    'Position',
    'Club',
    'League',
    'Age',
    'Minutes',
    'Transfer Value (£M)',
    'Wage (£k/wk)',
    'Highlighted Stat',
    'Notes',
    'Added At',
  ];
  const rows = list.map((p) => [
    p.player_key,
    csvEscape(p.player_name),
    csvEscape(p.position),
    csvEscape(p.club_name),
    csvEscape(p.league),
    p.age ?? '',
    p.minutes_played ?? '',
    p.transfer_value_m ?? '',
    p.wage_per_week_k ?? '',
    csvEscape(p.primary_stat),
    csvEscape(p.notes),
    csvEscape(p.added_at ? p.added_at.slice(0, 10) : ''),
  ]);

  const csvContent = '\uFEFF' + [headers.join(','), ...rows.map((r) => r.join(','))].join('\n');
  const blob = new Blob([csvContent], { type: 'text/csv;charset=utf-8;' });
  const url = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.setAttribute('href', url);
  link.setAttribute('download', `FM_Scouting_Shortlist_${new Date().toISOString().slice(0, 10)}.csv`);
  document.body.appendChild(link);
  link.click();
  document.body.removeChild(link);
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

export async function copyPlayerKeysToClipboard(items?: ShortlistedPlayer[]): Promise<number> {
  const list = items && items.length > 0 ? items : getShortlist();
  if (list.length === 0) return 0;
  const ids = list.map((p) => p.player_key).join(', ');

  if (typeof navigator !== 'undefined' && navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
    try {
      await navigator.clipboard.writeText(ids);
      return list.length;
    } catch {
      // Fall through to execCommand fallback
    }
  }

  if (typeof document !== 'undefined') {
    const textarea = document.createElement('textarea');
    textarea.value = ids;
    textarea.setAttribute('readonly', '');
    textarea.style.position = 'fixed';
    textarea.style.opacity = '0';
    textarea.style.pointerEvents = 'none';
    document.body.appendChild(textarea);
    textarea.select();
    const ok = document.execCommand('copy');
    document.body.removeChild(textarea);
    if (ok) return list.length;
  }

  throw new Error('Clipboard copy is not permitted in this browser context');
}

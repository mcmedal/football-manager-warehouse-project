'use client';

import React, { useState, useMemo } from 'react';
import Link from 'next/link';
import {
  Star,
  Download,
  Copy,
  Check,
  Trash2,
  ExternalLink,
  Search,
  GitCompare,
  Pencil,
  X,
  RotateCcw,
} from 'lucide-react';
import {
  useShortlist,
  exportShortlistCSV,
  copyPlayerKeysToClipboard,
  ShortlistedPlayer,
} from '@/lib/shortlist';

type PosCategory = 'ALL' | 'GK' | 'DEF' | 'MID' | 'ATT';
type SortOption = 'added_desc' | 'value_asc' | 'value_desc' | 'wage_asc' | 'age_asc' | 'name_asc';

function matchesPositionCategory(position: string | undefined, category: PosCategory): boolean {
  if (category === 'ALL') return true;
  const pos = (position || '').toLowerCase();
  if (category === 'GK') return pos.includes('goalkeeper');
  if (category === 'DEF') {
    return (
      pos.includes('defender') ||
      pos.includes('wingback') ||
      pos.includes('wing back') ||
      pos.includes('back')
    );
  }
  if (category === 'MID') {
    return pos.includes('midfielder') && !pos.includes('attacking midfielder');
  }
  if (category === 'ATT') {
    return (
      pos.includes('striker') ||
      pos.includes('forward') ||
      pos.includes('winger') ||
      pos.includes('attacking midfielder')
    );
  }
  return true;
}

function formatTransferValue(value?: number): string {
  if (value === undefined || value === null) return 'Undisclosed';
  if (value === 0) return 'Free';
  return `£${value}M`;
}

export default function ShortlistPage() {
  const { shortlist, remove, updateNotes, clear } = useShortlist();
  const [searchTerm, setSearchTerm] = useState('');
  const [posFilter, setPosFilter] = useState<PosCategory>('ALL');
  const [sortBy, setSortBy] = useState<SortOption>('added_desc');
  const [copied, setCopied] = useState(false);
  const [copyError, setCopyError] = useState<string | null>(null);
  const [confirmClear, setConfirmClear] = useState(false);

  // Inline note editing state
  const [editingKey, setEditingKey] = useState<number | null>(null);
  const [noteDraft, setNoteDraft] = useState('');

  // Compare selection (up to 2 players)
  const [compareSelection, setCompareSelection] = useState<number[]>([]);

  // Active compare keys filtered against current shortlist so removed players drop automatically
  const activeCompareKeys = useMemo(() => {
    const existing = new Set(shortlist.map((p) => p.player_key));
    return compareSelection.filter((k) => existing.has(k));
  }, [compareSelection, shortlist]);

  const toggleComparePick = (playerKey: number) => {
    setCompareSelection((prev) => {
      const existing = prev.filter((k) => shortlist.some((p) => p.player_key === k));
      if (existing.includes(playerKey)) {
        return existing.filter((k) => k !== playerKey);
      }
      if (existing.length >= 2) {
        return [existing[1], playerKey];
      }
      return [...existing, playerKey];
    });
  };

  // Filtered and sorted shortlist
  const filtered = useMemo(() => {
    const q = searchTerm.toLowerCase().trim();
    const list = shortlist.filter((p) => {
      const matchSearch =
        q.length === 0 ||
        (p.player_name || '').toLowerCase().includes(q) ||
        (p.club_name || '').toLowerCase().includes(q) ||
        (p.league || '').toLowerCase().includes(q) ||
        (p.notes || '').toLowerCase().includes(q);

      const matchPos = matchesPositionCategory(p.position, posFilter);
      return matchSearch && matchPos;
    });

    const sorted = [...list];
    sorted.sort((a: ShortlistedPlayer, b: ShortlistedPlayer) => {
      switch (sortBy) {
        case 'added_desc':
          return (b.added_at || '').localeCompare(a.added_at || '');
        case 'value_asc':
          return (a.transfer_value_m ?? Number.MAX_SAFE_INTEGER) - (b.transfer_value_m ?? Number.MAX_SAFE_INTEGER);
        case 'value_desc':
          return (b.transfer_value_m ?? -1) - (a.transfer_value_m ?? -1);
        case 'wage_asc':
          return (a.wage_per_week_k ?? Number.MAX_SAFE_INTEGER) - (b.wage_per_week_k ?? Number.MAX_SAFE_INTEGER);
        case 'age_asc':
          return (a.age || 99) - (b.age || 99);
        case 'name_asc':
          return (a.player_name || '').localeCompare(b.player_name || '');
        default:
          return 0;
      }
    });
    return sorted;
  }, [shortlist, searchTerm, posFilter, sortBy]);

  // Aggregate KPIs
  const stats = useMemo(() => {
    if (shortlist.length === 0) {
      return { avgAge: 0, totalVal: 0, avgWage: 0 };
    }
    const validAges = shortlist.filter((p) => typeof p.age === 'number' && p.age > 0);
    const avgAge =
      validAges.length > 0
        ? +(validAges.reduce((sum, p) => sum + p.age, 0) / validAges.length).toFixed(1)
        : 0;
    const totalVal = +shortlist
      .reduce((sum, p) => sum + (typeof p.transfer_value_m === 'number' ? p.transfer_value_m : 0), 0)
      .toFixed(1);
    const validWages = shortlist.filter((p) => typeof p.wage_per_week_k === 'number');
    const avgWage =
      validWages.length > 0
        ? +(validWages.reduce((sum, p) => sum + (p.wage_per_week_k || 0), 0) / validWages.length).toFixed(2)
        : 0;
    return { avgAge, totalVal, avgWage };
  }, [shortlist]);

  // Category counts for filter pills
  const categoryCounts = useMemo(() => {
    const counts: Record<PosCategory, number> = { ALL: shortlist.length, GK: 0, DEF: 0, MID: 0, ATT: 0 };
    for (const p of shortlist) {
      if (matchesPositionCategory(p.position, 'GK')) counts.GK += 1;
      else if (matchesPositionCategory(p.position, 'DEF')) counts.DEF += 1;
      else if (matchesPositionCategory(p.position, 'MID')) counts.MID += 1;
      else if (matchesPositionCategory(p.position, 'ATT')) counts.ATT += 1;
    }
    return counts;
  }, [shortlist]);

  const handleCopyIds = async () => {
    setCopyError(null);
    const targets = filtered.length > 0 ? filtered : shortlist;
    try {
      const count = await copyPlayerKeysToClipboard(targets);
      if (count > 0) {
        setCopied(true);
        setTimeout(() => setCopied(false), 2500);
      }
    } catch (err) {
      console.error('Failed to copy player IDs:', err);
      setCopyError('Copy blocked by browser');
      setTimeout(() => setCopyError(null), 3000);
    }
  };

  const handleStartEditNote = (player: ShortlistedPlayer) => {
    setEditingKey(player.player_key);
    setNoteDraft(player.notes || '');
  };

  const handleSaveNote = (playerKey: number) => {
    updateNotes(playerKey, noteDraft);
    setEditingKey(null);
    setNoteDraft('');
  };

  return (
    <div className="animate-fade-in" style={{ paddingBottom: '5rem' }}>
      {/* Header */}
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start', marginBottom: '2rem', flexWrap: 'wrap', gap: '1rem' }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: '0.75rem' }}>
          <div style={{ padding: '0.55rem', borderRadius: '10px', background: 'rgba(245, 158, 11, 0.12)', color: '#f59e0b', border: '1px solid rgba(245, 158, 11, 0.25)' }}>
            <Star size={24} fill="#f59e0b" />
          </div>
          <div>
            <h1 style={{ fontSize: '1.75rem', fontWeight: 700, margin: 0, letterSpacing: '-0.02em' }}>
              Custom Shortlists &amp; FM Export
            </h1>
            <p style={{ margin: 0, fontSize: '0.875rem', color: 'var(--text-dim)' }}>
              Target recruitment board with 1-click Football Manager CSV export, scouting notes &amp; player ID copying
            </p>
          </div>
        </div>

        {/* Action Buttons */}
        <div style={{ display: 'flex', gap: '0.75rem', flexWrap: 'wrap', alignItems: 'center' }}>
          {activeCompareKeys.length === 2 && (
            <Link
              href={`/compare?p1=${activeCompareKeys[0]}&p2=${activeCompareKeys[1]}`}
              className="btn-secondary"
              style={{
                padding: '0.6rem 1rem',
                fontSize: '0.85rem',
                border: '1px solid rgba(139, 92, 246, 0.45)',
                background: 'rgba(139, 92, 246, 0.15)',
                color: '#c4b5fd',
              }}
            >
              <GitCompare size={16} />
              <span>Compare Selected (2)</span>
            </Link>
          )}

          <button
            type="button"
            onClick={handleCopyIds}
            disabled={shortlist.length === 0}
            style={{
              padding: '0.6rem 1rem',
              borderRadius: '8px',
              border: copyError
                ? '1px solid rgba(239, 68, 68, 0.45)'
                : '1px solid rgba(56, 189, 248, 0.3)',
              background: copied
                ? 'rgba(16, 185, 129, 0.2)'
                : copyError
                ? 'rgba(239, 68, 68, 0.15)'
                : 'rgba(56, 189, 248, 0.1)',
              color: copied ? '#34d399' : copyError ? '#f87171' : '#38bdf8',
              fontSize: '0.85rem',
              fontWeight: 600,
              cursor: shortlist.length === 0 ? 'not-allowed' : 'pointer',
              opacity: shortlist.length === 0 ? 0.5 : 1,
              display: 'flex',
              alignItems: 'center',
              gap: '0.5rem',
              transition: 'all 0.2s',
            }}
          >
            {copied ? <Check size={16} /> : <Copy size={16} />}
            <span>{copied ? 'Copied IDs!' : copyError || 'Copy Player IDs'}</span>
          </button>

          <button
            type="button"
            onClick={() => exportShortlistCSV(filtered.length > 0 ? filtered : shortlist)}
            disabled={shortlist.length === 0}
            className="btn-primary"
            style={{
              padding: '0.6rem 1.25rem',
              fontSize: '0.85rem',
              display: 'flex',
              alignItems: 'center',
              gap: '0.5rem',
              cursor: shortlist.length === 0 ? 'not-allowed' : 'pointer',
              opacity: shortlist.length === 0 ? 0.5 : 1,
            }}
          >
            <Download size={16} />
            <span>Export FM Shortlist (.csv)</span>
          </button>

          {shortlist.length > 0 && (
            confirmClear ? (
              <div style={{ display: 'flex', gap: '0.35rem', alignItems: 'center' }}>
                <button
                  type="button"
                  onClick={() => {
                    clear();
                    setCompareSelection([]);
                    setConfirmClear(false);
                  }}
                  style={{
                    padding: '0.55rem 0.85rem',
                    borderRadius: '8px',
                    border: '1px solid rgba(239, 68, 68, 0.5)',
                    background: 'rgba(239, 68, 68, 0.2)',
                    color: '#fca5a5',
                    fontSize: '0.8rem',
                    fontWeight: 700,
                    cursor: 'pointer',
                  }}
                >
                  Confirm Clear
                </button>
                <button
                  type="button"
                  onClick={() => setConfirmClear(false)}
                  style={{
                    padding: '0.55rem 0.65rem',
                    borderRadius: '8px',
                    border: '1px solid rgba(255, 255, 255, 0.12)',
                    background: 'rgba(255, 255, 255, 0.05)',
                    color: 'var(--text-muted)',
                    fontSize: '0.8rem',
                    cursor: 'pointer',
                  }}
                >
                  Cancel
                </button>
              </div>
            ) : (
              <button
                type="button"
                onClick={() => setConfirmClear(true)}
                title="Clear all shortlisted players"
                style={{
                  padding: '0.6rem 0.85rem',
                  borderRadius: '8px',
                  border: '1px solid rgba(239, 68, 68, 0.25)',
                  background: 'rgba(239, 68, 68, 0.08)',
                  color: '#f87171',
                  fontSize: '0.82rem',
                  fontWeight: 600,
                  cursor: 'pointer',
                  display: 'flex',
                  alignItems: 'center',
                  gap: '0.4rem',
                }}
              >
                <RotateCcw size={14} />
                <span>Clear</span>
              </button>
            )
          )}
        </div>
      </div>

      {/* Aggregate KPI Summary Cards */}
      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(200px, 1fr))', gap: '1rem', marginBottom: '1.5rem' }}>
        <div className="glass-card" style={{ padding: '1rem 1.25rem' }}>
          <span style={{ fontSize: '0.75rem', color: 'var(--text-dim)', textTransform: 'uppercase', display: 'block', fontWeight: 600 }}>
            Bookmarked Targets
          </span>
          <div className="mono-number" style={{ fontSize: '1.75rem', fontWeight: 800, color: '#f59e0b', marginTop: '4px' }}>
            {shortlist.length} <span style={{ fontSize: '0.9rem', color: 'var(--text-dim)', fontWeight: 500 }}>players</span>
          </div>
        </div>

        <div className="glass-card" style={{ padding: '1rem 1.25rem' }}>
          <span style={{ fontSize: '0.75rem', color: 'var(--text-dim)', textTransform: 'uppercase', display: 'block', fontWeight: 600 }}>
            Average Target Age
          </span>
          <div className="mono-number" style={{ fontSize: '1.75rem', fontWeight: 800, color: '#38bdf8', marginTop: '4px' }}>
            {stats.avgAge} <span style={{ fontSize: '0.9rem', color: 'var(--text-dim)', fontWeight: 500 }}>yrs</span>
          </div>
        </div>

        <div className="glass-card" style={{ padding: '1rem 1.25rem' }}>
          <span style={{ fontSize: '0.75rem', color: 'var(--text-dim)', textTransform: 'uppercase', display: 'block', fontWeight: 600 }}>
            Combined Transfer Value
          </span>
          <div className="mono-number" style={{ fontSize: '1.75rem', fontWeight: 800, color: '#34d399', marginTop: '4px' }}>
            £{stats.totalVal}M
          </div>
        </div>

        <div className="glass-card" style={{ padding: '1rem 1.25rem' }}>
          <span style={{ fontSize: '0.75rem', color: 'var(--text-dim)', textTransform: 'uppercase', display: 'block', fontWeight: 600 }}>
            Average Wage / Wk
          </span>
          <div className="mono-number" style={{ fontSize: '1.75rem', fontWeight: 800, color: '#fff', marginTop: '4px' }}>
            £{stats.avgWage}k
          </div>
        </div>
      </div>

      {/* Filter / Search / Sort Bar */}
      <div
        className="glass-card"
        style={{
          padding: '1rem 1.25rem',
          marginBottom: '1.5rem',
          display: 'flex',
          justifyContent: 'space-between',
          alignItems: 'center',
          flexWrap: 'wrap',
          gap: '1rem',
        }}
      >
        {/* Search */}
        <div style={{ position: 'relative', minWidth: '240px', flex: '1 1 240px', maxWidth: '340px' }}>
          <Search size={16} style={{ position: 'absolute', left: '12px', top: '50%', transform: 'translateY(-50%)', color: 'var(--text-dim)' }} />
          <input
            type="text"
            placeholder="Search targets by name, club, or note..."
            value={searchTerm}
            onChange={(e) => setSearchTerm(e.target.value)}
            style={{
              width: '100%',
              padding: '0.55rem 0.75rem 0.55rem 2.25rem',
              borderRadius: '8px',
              background: 'rgba(0,0,0,0.35)',
              border: '1px solid rgba(255,255,255,0.1)',
              color: '#fff',
              fontSize: '0.85rem',
            }}
          />
        </div>

        {/* Position Filter Pills */}
        <div style={{ display: 'flex', gap: '0.45rem', flexWrap: 'wrap' }}>
          {(
            [
              { id: 'ALL', label: 'All Roles' },
              { id: 'GK', label: 'Goalkeepers' },
              { id: 'DEF', label: 'Defenders' },
              { id: 'MID', label: 'Midfielders' },
              { id: 'ATT', label: 'Attackers' },
            ] as { id: PosCategory; label: string }[]
          ).map((item) => (
            <button
              key={item.id}
              type="button"
              onClick={() => setPosFilter(item.id)}
              style={{
                padding: '0.42rem 0.8rem',
                borderRadius: '20px',
                border: posFilter === item.id ? '1px solid #38bdf8' : '1px solid rgba(255,255,255,0.08)',
                background: posFilter === item.id ? 'rgba(56, 189, 248, 0.15)' : 'rgba(255,255,255,0.03)',
                color: posFilter === item.id ? '#38bdf8' : 'var(--text-muted)',
                fontSize: '0.8rem',
                fontWeight: 600,
                cursor: 'pointer',
              }}
            >
              {item.label} ({categoryCounts[item.id]})
            </button>
          ))}
        </div>

        {/* Sort Order */}
        <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem' }}>
          <span style={{ fontSize: '0.75rem', color: 'var(--text-dim)', fontWeight: 600 }}>SORT:</span>
          <select
            value={sortBy}
            onChange={(e) => setSortBy(e.target.value as SortOption)}
            style={{
              background: 'rgba(0,0,0,0.35)',
              border: '1px solid rgba(255,255,255,0.12)',
              borderRadius: '8px',
              padding: '0.45rem 0.7rem',
              color: '#fff',
              fontSize: '0.8rem',
              cursor: 'pointer',
            }}
          >
            <option value="added_desc" style={{ background: '#131722' }}>Recently Added</option>
            <option value="value_asc" style={{ background: '#131722' }}>Value: Low to High</option>
            <option value="value_desc" style={{ background: '#131722' }}>Value: High to Low</option>
            <option value="wage_asc" style={{ background: '#131722' }}>Wage: Low to High</option>
            <option value="age_asc" style={{ background: '#131722' }}>Age: Youngest First</option>
            <option value="name_asc" style={{ background: '#131722' }}>Name: A → Z</option>
          </select>
        </div>
      </div>

      {/* Compare hint banner when user picks 1 player */}
      {activeCompareKeys.length === 1 && (
        <div
          style={{
            marginBottom: '1rem',
            padding: '0.6rem 1rem',
            borderRadius: '8px',
            background: 'rgba(139, 92, 246, 0.1)',
            border: '1px solid rgba(139, 92, 246, 0.3)',
            color: '#ddd6fe',
            fontSize: '0.8rem',
            display: 'flex',
            justifyContent: 'space-between',
            alignItems: 'center',
          }}
        >
          <span>Select 1 more shortlisted target using its Compare button to launch Head-to-Head comparison.</span>
          <button
            type="button"
            onClick={() => setCompareSelection([])}
            style={{ color: '#c4b5fd', fontSize: '0.75rem', fontWeight: 600, cursor: 'pointer' }}
          >
            Clear selection
          </button>
        </div>
      )}

      {/* Target Player Cards */}
      {shortlist.length === 0 ? (
        <div className="glass-card" style={{ padding: '4rem 2rem', textAlign: 'center' }}>
          <div style={{ width: '52px', height: '52px', borderRadius: '50%', background: 'rgba(245, 158, 11, 0.12)', border: '1px solid rgba(245, 158, 11, 0.25)', color: '#f59e0b', display: 'flex', alignItems: 'center', justifyContent: 'center', margin: '0 auto 1.25rem auto' }}>
            <Star size={24} />
          </div>
          <h2 style={{ fontSize: '1.25rem', fontWeight: 700, margin: '0 0 0.5rem 0' }}>
            No Targets Bookmarked Yet
          </h2>
          <p style={{ color: 'var(--text-dim)', fontSize: '0.875rem', maxWidth: '460px', margin: '0 auto 1.5rem auto' }}>
            Pin players using the star icon across the Hub, Screener, 4-Quadrant Scatter, Succession engine, or Player Dossier to curate your transfer shortlist.
          </p>
          <div style={{ display: 'flex', gap: '0.75rem', justifyContent: 'center', flexWrap: 'wrap' }}>
            <Link href="/screener" className="btn-primary" style={{ padding: '0.6rem 1.25rem', fontSize: '0.85rem', textDecoration: 'none' }}>
              Launch Screener
            </Link>
            <Link href="/scatter" className="btn-secondary" style={{ padding: '0.6rem 1.25rem', fontSize: '0.85rem', textDecoration: 'none' }}>
              4-Quadrant Scatter
            </Link>
            <Link href="/succession" className="btn-secondary" style={{ padding: '0.6rem 1.25rem', fontSize: '0.85rem', textDecoration: 'none' }}>
              Succession Engine
            </Link>
          </div>
        </div>
      ) : filtered.length === 0 ? (
        <div className="glass-card" style={{ padding: '3rem', textAlign: 'center', color: 'var(--text-dim)' }}>
          <p style={{ marginBottom: '1rem' }}>
            No shortlisted players matched {searchTerm ? `"${searchTerm}"` : 'your search'} in the selected role.
          </p>
          <button
            type="button"
            onClick={() => {
              setSearchTerm('');
              setPosFilter('ALL');
            }}
            className="btn-secondary"
            style={{ fontSize: '0.8rem' }}
          >
            Reset Filters
          </button>
        </div>
      ) : (
        <div style={{ display: 'flex', flexDirection: 'column', gap: '0.75rem' }}>
          {filtered.map((player) => {
            const isPickedForCompare = activeCompareKeys.includes(player.player_key);
            const isEditingNote = editingKey === player.player_key;

            return (
              <div
                key={player.player_key}
                className="glass-card"
                style={{
                  padding: '1rem 1.25rem',
                  display: 'grid',
                  gridTemplateColumns: 'repeat(auto-fit, minmax(150px, 1fr))',
                  gap: '1rem',
                  alignItems: 'center',
                  borderColor: isPickedForCompare ? 'rgba(139, 92, 246, 0.5)' : undefined,
                }}
              >
                {/* Player Name & Role */}
                <div style={{ gridColumn: 'span 2' }}>
                  <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem', flexWrap: 'wrap' }}>
                    <Link
                      href={`/player/${player.player_key}`}
                      style={{ fontWeight: 700, fontSize: '0.98rem', color: '#fff', textDecoration: 'none' }}
                    >
                      {player.player_name}
                    </Link>
                    <span className="badge badge-position" style={{ fontSize: '0.68rem', padding: '0.15rem 0.5rem' }}>
                      {player.position}
                    </span>
                  </div>
                  <div style={{ fontSize: '0.78rem', color: 'var(--text-dim)', marginTop: '4px' }}>
                    {player.club_name}{player.league ? ` (${player.league})` : ''}
                  </div>

                  {/* Inline Scouting Notes */}
                  {isEditingNote ? (
                    <div style={{ display: 'flex', gap: '0.4rem', marginTop: '0.5rem', alignItems: 'center' }}>
                      <input
                        type="text"
                        value={noteDraft}
                        onChange={(e) => setNoteDraft(e.target.value)}
                        onKeyDown={(e) => {
                          if (e.key === 'Enter') handleSaveNote(player.player_key);
                          if (e.key === 'Escape') setEditingKey(null);
                        }}
                        placeholder="Add scout note (e.g. Priority target, £8M release)..."
                        autoFocus
                        style={{
                          flex: 1,
                          padding: '0.35rem 0.6rem',
                          borderRadius: '6px',
                          background: 'rgba(0,0,0,0.4)',
                          border: '1px solid rgba(245, 158, 11, 0.45)',
                          color: '#fff',
                          fontSize: '0.75rem',
                        }}
                      />
                      <button
                        type="button"
                        onClick={() => handleSaveNote(player.player_key)}
                        style={{
                          padding: '0.35rem 0.6rem',
                          borderRadius: '6px',
                          background: 'rgba(16, 185, 129, 0.2)',
                          border: '1px solid rgba(16, 185, 129, 0.4)',
                          color: '#34d399',
                          fontSize: '0.72rem',
                          fontWeight: 600,
                        }}
                      >
                        Save
                      </button>
                      <button
                        type="button"
                        onClick={() => setEditingKey(null)}
                        style={{
                          padding: '0.35rem',
                          borderRadius: '6px',
                          background: 'rgba(255,255,255,0.06)',
                          color: 'var(--text-muted)',
                        }}
                      >
                        <X size={13} />
                      </button>
                    </div>
                  ) : (
                    <div style={{ display: 'flex', alignItems: 'center', gap: '0.45rem', marginTop: '5px' }}>
                      {player.notes && (
                        <span style={{ fontSize: '0.72rem', color: '#fbbf24', fontStyle: 'italic' }}>
                          📝 {player.notes}
                        </span>
                      )}
                      <button
                        type="button"
                        onClick={() => handleStartEditNote(player)}
                        style={{
                          display: 'inline-flex',
                          alignItems: 'center',
                          gap: '0.25rem',
                          fontSize: '0.7rem',
                          color: 'var(--text-dim)',
                          cursor: 'pointer',
                        }}
                        title={player.notes ? 'Edit scouting note' : 'Add scouting note'}
                      >
                        <Pencil size={11} />
                        <span>{player.notes ? 'Edit note' : 'Add note'}</span>
                      </button>
                    </div>
                  )}
                </div>

                {/* Bio & Minutes */}
                <div>
                  <div style={{ fontSize: '0.82rem', color: '#fff' }}>
                    Age: <strong className="mono-number" style={{ color: '#38bdf8' }}>{player.age || '-'} yrs</strong>
                  </div>
                  <div style={{ fontSize: '0.75rem', color: 'var(--text-dim)', marginTop: '2px' }}>
                    {player.minutes_played ? `${player.minutes_played.toLocaleString()} mins played` : 'Minutes N/A'}
                  </div>
                </div>

                {/* Valuation & Wage */}
                <div>
                  <div className="mono-number" style={{ fontSize: '0.88rem', fontWeight: 700, color: '#34d399' }}>
                    {formatTransferValue(player.transfer_value_m)}
                  </div>
                  <div className="mono-number" style={{ fontSize: '0.75rem', color: 'var(--text-dim)', marginTop: '2px' }}>
                    {player.wage_per_week_k !== undefined && player.wage_per_week_k !== null
                      ? `£${player.wage_per_week_k}k/wk`
                      : '-'}
                  </div>
                </div>

                {/* Key Stat / Reason */}
                <div>
                  <span style={{ fontSize: '0.68rem', color: 'var(--text-dim)', display: 'block', textTransform: 'uppercase' }}>
                    Highlighted Output
                  </span>
                  <span style={{ fontSize: '0.8rem', fontWeight: 600, color: '#38bdf8' }}>
                    {player.primary_stat || 'Target Scouted'}
                  </span>
                </div>

                {/* Action Buttons */}
                <div style={{ display: 'flex', gap: '0.45rem', alignItems: 'center', justifyContent: 'flex-end', flexWrap: 'wrap' }}>
                  <button
                    type="button"
                    onClick={() => toggleComparePick(player.player_key)}
                    title={isPickedForCompare ? 'Deselect from H2H compare' : 'Select for H2H compare'}
                    style={{
                      padding: '0.45rem 0.65rem',
                      borderRadius: '6px',
                      background: isPickedForCompare ? 'rgba(139, 92, 246, 0.22)' : 'rgba(255,255,255,0.05)',
                      border: isPickedForCompare ? '1px solid rgba(139, 92, 246, 0.55)' : '1px solid rgba(255,255,255,0.08)',
                      color: isPickedForCompare ? '#ddd6fe' : 'var(--text-muted)',
                      fontSize: '0.75rem',
                      fontWeight: 600,
                      cursor: 'pointer',
                      display: 'flex',
                      alignItems: 'center',
                      gap: '0.3rem',
                    }}
                  >
                    <GitCompare size={13} />
                    <span>{isPickedForCompare ? 'Picked' : 'Compare'}</span>
                  </button>

                  <Link
                    href={`/player/${player.player_key}`}
                    style={{
                      padding: '0.45rem 0.75rem',
                      borderRadius: '6px',
                      background: 'rgba(255,255,255,0.06)',
                      border: '1px solid rgba(255,255,255,0.08)',
                      color: '#fff',
                      fontSize: '0.75rem',
                      fontWeight: 600,
                      textDecoration: 'none',
                      display: 'flex',
                      alignItems: 'center',
                      gap: '0.35rem',
                    }}
                  >
                    <span>Profile</span>
                    <ExternalLink size={12} />
                  </Link>

                  <button
                    type="button"
                    onClick={() => remove(player.player_key)}
                    title="Remove from shortlist"
                    style={{
                      padding: '0.45rem',
                      borderRadius: '6px',
                      background: 'rgba(239, 68, 68, 0.1)',
                      border: '1px solid rgba(239, 68, 68, 0.25)',
                      color: '#f87171',
                      cursor: 'pointer',
                      display: 'flex',
                      alignItems: 'center',
                      justifyContent: 'center',
                    }}
                  >
                    <Trash2 size={14} />
                  </button>
                </div>
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}

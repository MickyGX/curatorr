const DAY = 86400000;
const PERIODS = { '7d': 7, '30d': 30, '3m': 91, '12m': 365, all: null };

// One bounded, user-scoped read per report. Audio averages are weighted by recorded
// events, with explicit coverage. No config writes, migrations or upstream calls.
export function buildReportPatterns(db, userId, now = Date.now(), {periodDefinitions = PERIODS, alignDays = false} = {}) {
  if (!userId && !alignDays) return {};
  const events = db.prepare(`SELECT p.started_at at,p.is_skip skip,m.genres,e.energy,e.danceability,e.bpm,e.track_year year
    FROM play_events p LEFT JOIN master_tracks m ON m.rating_key=p.plex_rating_key
    LEFT JOIN track_enrichment e ON e.rating_key=p.plex_rating_key
    WHERE p.user_plex_id=? AND p.started_at<=? ORDER BY p.started_at`).all(userId || '', now);
  const average = (rows, key) => {
    const values = rows.map(row => row[key]).filter(value => Number.isFinite(value) && value >= 0 && (key === 'bpm' ? value > 0 && value <= 400 : value <= 1));
    return { value: values.length ? values.reduce((sum, value) => sum + value, 0) / values.length : null, count: values.length };
  };
  const calendarEnd=new Date(now);calendarEnd.setUTCHours(0,0,0,0);
  const calendarStart=+calendarEnd-363*DAY,calendarCounts=new Map();
  for(const event of events){if(event.at<calendarStart)continue;const day=new Date(event.at).toISOString().slice(0,10);calendarCounts.set(day,(calendarCounts.get(day)||0)+1);}
  const calendar=Array.from({length:364},(_,i)=>{const at=calendarStart+i*DAY;return {at,count:calendarCounts.get(new Date(at).toISOString().slice(0,10))||0};});
  return Object.fromEntries(Object.entries(periodDefinitions).map(([period, days]) => {
    const today=new Date(now);today.setUTCHours(0,0,0,0);
    const since = days ? alignDays ? +today-(days-1)*DAY : now-days*DAY : 0;
    const current = events.filter(event => event.at >= since);
    const previous = days ? events.filter(event => event.at >= since - days * DAY && event.at < since) : [];
    const rhythm = Array(168).fill(0), tags = new Map(), decades = new Map();
    let tagged = 0, dated = 0;
    for (const event of current) {
      const date = new Date(event.at);
      rhythm[((date.getUTCDay() + 6) % 7) * 24 + date.getUTCHours()]++;
      let genres = [];
      try { genres = JSON.parse(event.genres || '[]'); } catch { /* missing metadata */ }
      if (Array.isArray(genres)) {
        const names = [...new Set(genres.filter(name => typeof name === 'string' && name.trim()).map(name => name.trim()))];
        if (names.length) tagged++;
        for (const name of names) tags.set(name, (tags.get(name) || 0) + 1);
      }
      if (Number.isInteger(event.year) && event.year >= 1900 && event.year <= new Date(now).getUTCFullYear()) {
        dated++; const decade = Math.floor(event.year / 10) * 10;
        decades.set(decade, (decades.get(decade) || 0) + 1);
      }
    }
    return [period, { total: current.length, previousTotal: previous.length, since, until: now, rhythm, tagged, dated, calendar,
      tags: [...tags].sort((a, b) => b[1] - a[1]).slice(0, 8), decades: [...decades].sort((a, b) => a[0] - b[0]),
      profile: ['energy', 'danceability', 'bpm'].map(key => ({ key, current: average(current, key), previous: average(previous, key) })) }];
  }));
}

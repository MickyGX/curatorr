// Editorial artwork groups only display images that actually loaded.
export async function selectHeroArtwork(candidates, load, limit = 3) {
  const sources = [...new Set(candidates)].slice(0, 24);
  const selected = [];
  for (let i = 0; i < sources.length && selected.length < limit; i += 3) {
    const images = await Promise.all(sources.slice(i, i + 3).map(src => load(src).catch(() => null)));
    selected.push(...images.filter(Boolean).slice(0, limit - selected.length));
  }
  return selected;
}

const coverRequests = new Map();
function loadCover(src) {
  if (coverRequests.has(src)) return coverRequests.get(src);
  const request = new Promise(resolve => {
    const image = new Image();
    const finish = result => {
      clearTimeout(timer);
      image.onload = image.onerror = null;
      resolve(result);
    };
    const timer = setTimeout(() => { finish(null); image.src = ''; }, 6000);
    image.onload = () => finish(image.naturalWidth > 0 ? image : null);
    image.onerror = () => finish(null);
    image.className = 'fan-cover';
    image.alt = '';
    image.src = src;
  });
  coverRequests.set(src, request);
  return request;
}

if (typeof document !== 'undefined') {
  const groups = [
    { grid: '[data-report-artists]', cards: 'template[data-report-artist-card]', limit: 4, unavailable: 'No artist artwork available for this period.', empty: 'No listening recorded this period.' },
    { grid: '[data-report-albums]', cards: 'template[data-report-album-card]', limit: 6, unavailable: 'No albums with available artwork in this period.', empty: 'No albums heard this period.' },
    { grid: '[data-report-trends]', cards: 'template[data-report-trend-card]', limit: 5, unavailable: 'No rotation artists with available artwork in this period.', empty: 'No listening recorded this period.' },
    { grid: '[data-overview-mosaic]', cards: 'template[data-overview-mosaic-card]', limit: 6, unavailable: 'No artist artwork available yet.', empty: 'No listening recorded in this period.' },
    { grid: '[data-overview-artists]', cards: 'template[data-overview-artist-card]', limit: 6, unavailable: 'No artists with available artwork in this period.', empty: 'No listening recorded in this period.' },
    { grid: '[data-overview-rediscovery]', cards: 'template[data-overview-rediscovery-card]', limit: 4, unavailable: 'No rediscovery tracks with available artwork yet.', empty: 'Not enough listening history for rediscovery yet.' },
    { grid: '[data-overview-recent]', cards: 'template[data-overview-recent-card]', limit: 6, unavailable: 'No recent tracks with available artwork yet.', empty: 'No listening recorded.' },
    { grid: '[data-unheard-artwork]', cards: 'template[data-unheard-card]', unavailable: 'No unheard albums with available artwork yet.', empty: 'No unheard albums in your current library.' },
    { grid: '[data-arrivals-artwork]', cards: 'template[data-arrival-card]', unavailable: 'No recently added albums with available artwork yet.', empty: 'No completed requests matched to library albums yet. Music already in your library is above.' },
    { grid: '[data-recommendations-artwork]', cards: 'template[data-recommendation-card]', limit: 10, unavailable: 'No stored artist suggestions with available artwork yet.', empty: 'No stored artist suggestions for this listener.' },
    { grid: '[data-rediscovery-artwork]', cards: 'template[data-rediscovery-card]', limit: 4, unavailable: 'No rediscovery tracks with available artwork yet.', empty: 'Not enough listening history for rediscovery yet.' },
  ];
  for (const group of groups) {
    const grid = document.querySelector(group.grid);
    if (!grid) continue;
    const cards = [...document.querySelectorAll(group.cards)];
    selectHeroArtwork(cards.map(card => card.dataset.artworkSrc), loadCover, group.limit || 8).then(images => {
      const selected = images.map(image => {
        const template = cards.find(card => card.dataset.artworkSrc === image.getAttribute('src'));
        const card = template.content.firstElementChild.cloneNode(true);
        (card.matches('img') ? card : card.querySelector('img')).addEventListener('error', () => card.remove(), { once: true });
        return card;
      });
      if (!selected.length) {
        const empty = document.createElement('p');
        empty.className = 'empty';
        empty.textContent = cards.length ? group.unavailable : group.empty;
        selected.push(empty);
      }
      grid.replaceChildren(...selected);
      grid.removeAttribute('aria-busy');
    });
  }
  const fan = document.querySelector('.discovery-fan[data-artwork-candidates]');
  if (fan) {
    const candidates = JSON.parse(fan.dataset.artworkCandidates);
    selectHeroArtwork(candidates, loadCover).then(images => {
      fan.replaceChildren(...images);
      fan.hidden = images.length === 0;
    });
  }
  for(const cover of document.querySelectorAll('[data-playlist-cover]')){
    const candidates=JSON.parse(cover.dataset.artworkCandidates||'[]'),limit=Number(cover.dataset.artworkLimit)||4;
    selectHeroArtwork(candidates,loadCover,limit).then(images=>{
      const selected=images.length>=4?images.slice(0,4):images.slice(0,1);
      cover.classList.toggle('is-collage',selected.length===4);cover.replaceChildren(...selected.map(image=>{const copy=image.cloneNode();copy.alt='';copy.addEventListener('error',()=>cover.hidden=true,{once:true});return copy;}));
      cover.hidden=selected.length===0;cover.removeAttribute('aria-busy');
    });
  }

}

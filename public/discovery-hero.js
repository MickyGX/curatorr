// The decorative hero only displays album covers that actually loaded.
export async function selectHeroArtwork(candidates, load, limit = 3) {
  const sources = [...new Set(candidates)].slice(0, 24);
  const selected = [];
  for (let i = 0; i < sources.length && selected.length < limit; i += 3) {
    const images = await Promise.all(sources.slice(i, i + 3).map(src => load(src).catch(() => null)));
    selected.push(...images.filter(Boolean).slice(0, limit - selected.length));
  }
  return selected;
}

function loadCover(src) {
  return new Promise(resolve => {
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
}

if (typeof document !== 'undefined') {
  const fan = document.querySelector('.discovery-fan[data-artwork-candidates]');
  if (fan) {
    const candidates = JSON.parse(fan.dataset.artworkCandidates);
    selectHeroArtwork(candidates, loadCover).then(images => {
      fan.replaceChildren(...images);
      fan.hidden = images.length === 0;
    });
  }
}

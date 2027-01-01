// Scales the slides to the page, and shows them one at a time in full screen.
const deck = document.querySelector('.deck');
const items = [...document.querySelectorAll('.item')];
const button = document.getElementById('present');
const presenting = () => document.body.classList.contains('presenting');
let now = 0;

function fit() {
  const width = presenting()
    ? Math.min(innerWidth, innerHeight * 16 / 9)
    : Math.max(items[0].clientWidth - 4, 760);
  deck.querySelectorAll('.slide').forEach(s => s.style.setProperty('--s', width / 1920));
}

function show(n) {
  now = Math.max(0, Math.min(items.length - 1, n));
  items.forEach((item, i) => item.classList.toggle('now', i === now));
}

function start() {
  // Begin with the slide that is on the screen, or the first one.
  const seen = items.findIndex(item => item.getBoundingClientRect().bottom > innerHeight / 2);
  show(scrollY < deck.offsetTop / 2 || seen < 0 ? 0 : seen);
  document.body.classList.add('presenting');
  fit();
  // Where full screen is not available, the slides fill the window.
  document.documentElement.requestFullscreen?.().catch(() => {});
}

function stop() {
  if (!presenting()) return;
  document.body.classList.remove('presenting');
  fit();
  if (document.fullscreenElement) document.exitFullscreen();
  items[now].scrollIntoView({ behavior: 'instant' });
}

button.hidden = false;
button.addEventListener('click', start);
deck.addEventListener('click', event => {
  if (presenting()) show(now + (event.clientX < innerWidth / 3 ? -1 : 1));
});
addEventListener('keydown', event => {
  if (!presenting() || event.ctrlKey || event.metaKey || event.altKey) return;
  const to = {
    ArrowRight: now + 1, ArrowDown: now + 1, PageDown: now + 1, ' ': now + 1,
    ArrowLeft: now - 1, ArrowUp: now - 1, PageUp: now - 1,
    Home: 0, End: items.length - 1,
  }[event.key];
  if (event.key === 'Escape') stop();
  else if (to !== undefined) show(to);
  else return;
  event.preventDefault();
});
document.addEventListener('fullscreenchange', () => {
  if (!document.fullscreenElement) stop();
});
addEventListener('resize', fit);
fit();

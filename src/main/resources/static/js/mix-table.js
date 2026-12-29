/* The Mix card (fragments/detail-sections :: mix) on the catalog and timeframe detail pages: one panel per catalog,
   the Show buttons keep one measure's columns, every column or only the shares (the card's data-show, read by the CSS)
   and light up the hero box of the measure shown, and every
   header sorts its table, numbers by data-v (largest first on the first click), names A to Z first. */
(function () {
    'use strict';

    function initMix(card) {
        const tabs = card.querySelectorAll('[data-cd-mix-tab]');
        tabs.forEach((btn) => btn.addEventListener('click', () => {
            tabs.forEach((b) => {
                b.classList.toggle('is-on', b === btn);
                b.setAttribute('aria-pressed', String(b === btn));
            });
            card.querySelectorAll('[data-cd-mix-panel]').forEach((p) => { p.hidden = p.dataset.cdMixPanel !== btn.dataset.cdMixTab; });
        }));
        const shows = card.querySelectorAll('[data-cd-mix-show]');
        const highlight = () => document.querySelectorAll('.cd-bar[data-bar]').forEach((bar) => {
            bar.classList.toggle('is-hl', bar.dataset.bar === card.dataset.show);
        });
        shows.forEach((btn) => btn.addEventListener('click', () => {
            shows.forEach((b) => {
                b.classList.toggle('is-on', b === btn);
                b.setAttribute('aria-pressed', String(b === btn));
            });
            card.dataset.show = btn.dataset.cdMixShow;
            highlight();
        }));
        highlight();
        card.querySelectorAll('table').forEach((table) => {
            const heads = Array.from(table.querySelectorAll('[data-cd-sort]'));
            heads.forEach((btn, col) => btn.addEventListener('click', () => {
                const text = btn.dataset.cdSort === 'text';
                const dir = btn.classList.contains('is-active') ? (btn.dataset.dir === 'asc' ? 'desc' : 'asc') : (text ? 'asc' : 'desc');
                heads.forEach((h) => { h.classList.toggle('is-active', h === btn); delete h.dataset.dir; });
                btn.dataset.dir = dir;
                const body = table.tBodies[0];
                const value = (tr) => tr.cells[col].dataset.v || '';
                const rows = Array.from(body.rows).sort((a, b) => {
                    const c = text ? value(a).localeCompare(value(b)) : parseFloat(value(a)) - parseFloat(value(b));
                    return dir === 'asc' ? c : -c;
                });
                rows.forEach((tr) => body.appendChild(tr));
            }));
        });
    }

    document.addEventListener('DOMContentLoaded', () => {
        document.querySelectorAll('[data-cd-mix]').forEach(initMix);
    });
})();

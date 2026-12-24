/* Library page: switches the Over the years chart and its year pills between artists, albums, songs, plays
   and time listened, New per year between artists, albums and songs, and opens the full Months won list and, on a
   phone, the older years of Number ones by year (the selector bar is js/catalog-slice.js). */
(function () {
    'use strict';

    function press(buttons, active) {
        buttons.forEach((b) => {
            const on = b === active;
            b.classList.toggle('is-on', on);
            b.setAttribute('aria-pressed', String(on));
        });
    }

    function initYears(card) {
        const buttons = card.querySelectorAll('[data-cd-measure]');
        buttons.forEach((btn) => btn.addEventListener('click', () => {
            const measure = btn.dataset.cdMeasure;
            press(buttons, btn);
            card.querySelectorAll('[data-cd-stream]').forEach((svg) => { svg.toggleAttribute('hidden', svg.dataset.cdStream !== measure); });
            card.querySelectorAll('[data-cd-note]').forEach((note) => { note.hidden = note.dataset.cdNote !== measure; });
            card.querySelectorAll('[data-cd-pill]').forEach((pill) => { pill.hidden = pill.dataset.cdPill !== measure; });
        }));
    }

    function initNew(card) {
        const buttons = card.querySelectorAll('[data-cd-new-tab]');
        buttons.forEach((btn) => btn.addEventListener('click', () => {
            press(buttons, btn);
            card.querySelectorAll('[data-cd-new-panel]').forEach((p) => { p.hidden = p.dataset.cdNewPanel !== btn.dataset.cdNewTab; });
        }));
    }

    function initMore(list) {
        const btn = list.querySelector('[data-cd-more-btn]');
        if (!btn) return;
        btn.addEventListener('click', () => {
            const open = btn.getAttribute('aria-expanded') !== 'true';
            btn.setAttribute('aria-expanded', String(open));
            btn.textContent = open ? 'Show less' : btn.dataset.more;
            list.querySelectorAll('[data-cd-more-row]').forEach((row) => { row.hidden = !open; });
        });
    }

    function initOnes(card) {
        const btn = card.querySelector('[data-cd-ones-btn]');
        if (!btn) return;
        btn.addEventListener('click', () => {
            const open = card.classList.toggle('is-open');
            btn.setAttribute('aria-expanded', String(open));
            btn.textContent = open ? 'Show less' : btn.dataset.more;
        });
    }

    document.addEventListener('DOMContentLoaded', () => {
        document.querySelectorAll('[data-cd-ones]').forEach(initOnes);
        document.querySelectorAll('[data-cd-years]').forEach(initYears);
        document.querySelectorAll('[data-cd-new]').forEach(initNew);
        document.querySelectorAll('[data-cd-more]').forEach(initMore);
    });
})();

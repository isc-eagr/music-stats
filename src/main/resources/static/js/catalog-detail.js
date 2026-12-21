/* Catalog detail page: switches the Over the years chart and its year pills between artists, albums, songs, plays
   and time listened (the filter strip is js/catalog-slice.js). */
(function () {
    'use strict';

    function initYears(card) {
        const buttons = card.querySelectorAll('[data-cd-measure]');
        buttons.forEach((btn) => btn.addEventListener('click', () => {
            const measure = btn.dataset.cdMeasure;
            buttons.forEach((b) => {
                const on = b === btn;
                b.classList.toggle('is-on', on);
                b.setAttribute('aria-pressed', String(on));
            });
            card.querySelectorAll('[data-cd-stream]').forEach((svg) => { svg.toggleAttribute('hidden', svg.dataset.cdStream !== measure); });
            card.querySelectorAll('[data-cd-note]').forEach((note) => { note.hidden = note.dataset.cdNote !== measure; });
            card.querySelectorAll('[data-cd-pill]').forEach((pill) => { pill.hidden = pill.dataset.cdPill !== measure; });
        }));
    }

    document.addEventListener('DOMContentLoaded', () => {
        const card = document.querySelector('[data-cd-years]');
        if (card) initYears(card);
    });
})();

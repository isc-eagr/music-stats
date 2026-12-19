/*
 * Filter strip of the secondary catalog pages (fragments/catalog-slice.html): pick a filter (a catalog, Gender,
 * Release year or Listen year), then a value, and the page reloads with that value added to its URL.
 */
(function () {
    'use strict';

    function initFilters(strip) {
        const group = strip.querySelector('[data-cd-fgroup]');
        const lists = strip.querySelectorAll('[data-cd-fvals]');
        if (!group) return;
        group.addEventListener('change', () => {
            lists.forEach((list) => {
                list.hidden = list.dataset.cdFvals !== group.value;
                list.value = '';
            });
            const open = strip.querySelector('[data-cd-fvals="' + group.value + '"]');
            if (open) open.focus();
        });
        lists.forEach((list) => list.addEventListener('change', () => {
            if (!list.value) return;
            const url = new URL(window.location.href);
            url.searchParams.append(list.dataset.cdFvals, list.value);
            window.location.assign(url.toString());
        }));
    }

    document.addEventListener('DOMContentLoaded', () => {
        document.querySelectorAll('[data-cd-filters]').forEach(initFilters);
    });
})();

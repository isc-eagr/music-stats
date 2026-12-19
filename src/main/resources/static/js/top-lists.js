/*
 * "Top of" lists (fragments/top-lists.html) on the timeframe and catalog detail pages: the All / Male / Female
 * filter, and a larger copy of any thumbnail (.tf-im) on hover. Thumbnails are capped at 600px by the server,
 * so the preview reuses the same image without loading the full-size original.
 */
(function () {
    'use strict';

    const MAX_W = 260;
    const MAX_H = 360;
    const GAP = 12;

    function initTop(card) {
        const filters = card.querySelectorAll('[data-tf-filter]');
        filters.forEach((btn) => btn.addEventListener('click', () => {
            filters.forEach((b) => {
                const on = b === btn;
                b.classList.toggle('is-on', on);
                b.setAttribute('aria-pressed', String(on));
            });
            card.querySelectorAll('[data-tf-list]').forEach((list) => { list.hidden = list.dataset.tfList !== btn.dataset.tfFilter; });
        }));
    }

    function initZoom() {
        const box = document.createElement('div');
        box.className = 'tf-zoom';
        box.setAttribute('aria-hidden', 'true');
        const img = document.createElement('img');
        img.alt = '';
        box.appendChild(img);
        document.body.appendChild(box);
        let current = null;

        function hide() {
            current = null;
            box.classList.remove('is-on');
        }

        function show(thumb) {
            const src = thumb.querySelector('img');
            if (!src || !src.complete || !src.naturalWidth) return;
            current = thumb;
            img.src = src.currentSrc || src.src;
            box.className = 'tf-zoom';
            ['g-m', 'g-f', 'g-o'].forEach((c) => { if (thumb.classList.contains(c)) box.classList.add(c); });
            // The image's own proportions (2:3 artist photos, square covers), uncropped, within MAX_W x MAX_H
            const scale = Math.min(MAX_W / src.naturalWidth, MAX_H / src.naturalHeight);
            const w = Math.round(src.naturalWidth * scale), h = Math.round(src.naturalHeight * scale);
            box.style.width = w + 'px';
            box.style.height = h + 'px';
            // Right of the thumbnail when it fits, else left; vertically centred on it and kept inside the window
            const r = thumb.getBoundingClientRect();
            let left = r.right + GAP;
            if (left + w > window.innerWidth - 8) left = Math.max(8, r.left - GAP - w);
            const top = Math.min(Math.max(8, r.top + r.height / 2 - h / 2), window.innerHeight - h - 8);
            box.style.left = left + 'px';
            box.style.top = top + 'px';
            box.classList.add('is-on');
        }

        document.addEventListener('mouseover', (e) => {
            const thumb = e.target.closest ? e.target.closest('.tf-im') : null;
            if (thumb === current) return;
            if (thumb) show(thumb); else hide();
        });
        window.addEventListener('scroll', hide, true);
    }

    document.addEventListener('DOMContentLoaded', () => {
        document.querySelectorAll('[data-tf-top]').forEach(initTop);
        if (window.matchMedia('(hover: hover)').matches) initZoom();
    });
})();

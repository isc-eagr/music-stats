/*
 * Selector bar of the Library page and the catalog lists (fragments/catalog-slice.html): each field shows its
 * picks as chips and opens a menu of what is left to pick. Going from one menu to the next keeps the picks, so a
 * combination takes one reload: on Apply, or when the last menu closes with something changed. A chip's x reloads right
 * away when no menu is open. Esc puts everything back as it was.
 */
(function () {
    'use strict';

    function initBar(bar) {
        let open = null;
        const sels = Array.from(bar.querySelectorAll('.cs-sel'));

        const boxes = (sel) => Array.from(sel.querySelectorAll('input[type=checkbox]'));
        const changed = (sel) => boxes(sel).some((b) => b.checked !== b.defaultChecked);

        const TONES = ['is-m', 'is-f'];

        function chip(box) {
            const opt = box.closest('.cs-opt');
            const name = opt.textContent.trim();
            const el = document.createElement('span');
            el.className = 'multi-select-chip';
            TONES.forEach((tone) => el.classList.toggle(tone, opt.classList.contains(tone)));
            const label = document.createElement('span');
            label.textContent = name;
            const remove = document.createElement('button');
            remove.type = 'button';
            remove.className = 'multi-select-chip-remove';
            remove.dataset.csRemove = box.value;
            remove.title = 'Remove ' + name;
            remove.setAttribute('aria-label', remove.title);
            remove.textContent = '\u00d7';
            el.append(label, remove);
            return el;
        }

        // The field as the server draws it (fragments/catalog-slice.html), for picks not applied yet
        function paint(sel) {
            const picked = boxes(sel).filter((b) => b.checked);
            sel.querySelector('.multi-select-chips').replaceChildren(...picked.map(chip));
            sel.classList.toggle('is-on', picked.length > 0);
            TONES.forEach((tone) => sel.classList.toggle(tone, picked.length === 1 && picked[0].closest('.cs-opt').classList.contains(tone)));
        }

        function reset() {
            sels.forEach((sel) => {
                boxes(sel).forEach((b) => { b.checked = b.defaultChecked; });
                paint(sel);
            });
        }

        function show(sel) {
            open = sel;
            const menu = sel.querySelector('.cs-menu');
            menu.hidden = false;
            sel.querySelector('.cs-btn').setAttribute('aria-expanded', 'true');
            // Keep the menu inside the window
            menu.classList.toggle('is-right', menu.getBoundingClientRect().right > document.documentElement.clientWidth - 8);
            const search = menu.querySelector('[data-cs-search]');
            if (search && window.matchMedia('(hover: hover)').matches) search.focus();
        }

        function hide() {
            const sel = open;
            open = null;
            const menu = sel.querySelector('.cs-menu');
            menu.hidden = true;
            menu.classList.remove('is-right');
            sel.querySelector('.cs-btn').setAttribute('aria-expanded', 'false');
            const search = menu.querySelector('[data-cs-search]');
            if (search) {
                search.value = '';
                filter(sel, '');
            }
        }

        function apply() {
            if (open) hide();
            const edited = sels.filter(changed);
            if (edited.length === 0) return;
            const url = new URL(window.location.href);
            edited.forEach((sel) => {
                const param = sel.dataset.csParam;
                url.searchParams.delete(param);
                boxes(sel).filter((b) => b.checked).forEach((b) => url.searchParams.append(param, b.value));
            });
            bar.classList.add('is-loading');
            window.location.assign(url.toString());
        }

        function cancel() {
            const sel = open;
            reset();
            hide();
            sel.querySelector('.cs-btn').focus();
        }

        const plain = (text) => text.normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase();

        function filter(sel, text) {
            const wanted = plain(text.trim());
            sel.querySelectorAll('.cs-opt').forEach((opt) => { opt.hidden = !plain(opt.textContent).includes(wanted); });
        }

        // A picked option leaves the menu, so move on: back to an emptied search when it was searched for, else to the next option
        function pick(sel, box) {
            const search = sel.querySelector('[data-cs-search]');
            const all = boxes(sel);
            const left = (b) => !b.checked && !b.closest('.cs-opt').hidden;
            const next = all.slice(all.indexOf(box)).find(left) || all.filter(left).pop();
            paint(sel);
            if (search && search.value) {
                search.value = '';
                filter(sel, '');
                search.focus();
            } else if (next) {
                next.focus({ preventScroll: true });
            }
        }

        sels.forEach((sel) => {
            sel.querySelector('.cs-btn').addEventListener('click', () => {
                if (open === sel) {
                    apply();
                    return;
                }
                if (open) hide();
                show(sel);
            });
            sel.addEventListener('change', (e) => { if (e.target.type === 'checkbox') pick(sel, e.target); });
            sel.querySelector('.multi-select-chips').addEventListener('click', (e) => {
                const remove = e.target.closest('[data-cs-remove]');
                if (!remove) return;
                // The chip is gone by the time the click reaches the document, which would take it for a click outside
                e.stopPropagation();
                boxes(sel).find((b) => b.value === remove.dataset.csRemove).checked = false;
                paint(sel);
                if (open) sel.querySelector('.cs-btn').focus();
                else apply();
            });
            sel.querySelector('[data-cs-apply]').addEventListener('click', apply);
            sel.querySelector('[data-cs-none]').addEventListener('click', () => {
                boxes(sel).forEach((b) => { b.checked = false; });
                paint(sel);
            });
            const search = sel.querySelector('[data-cs-search]');
            if (search) search.addEventListener('input', () => filter(sel, search.value));
        });
        document.addEventListener('click', (e) => { if (open && !e.target.closest('.cs-sel')) apply(); });
        document.addEventListener('keydown', (e) => {
            if (!open) return;
            if (e.key === 'Escape') cancel();
            if (e.key === 'Enter' && open.contains(e.target) && e.target.tagName === 'INPUT') {
                e.preventDefault();
                // Enter on a search picks its first match, as in the list pages' chip search
                const match = e.target.type === 'search' && e.target.value.trim()
                    ? boxes(open).find((b) => !b.checked && !b.closest('.cs-opt').hidden) : null;
                if (match) match.click();
                else if (e.target.type !== 'search' || !e.target.value.trim()) apply();
            }
        });
        // Back button: the browser can restore the page as it was left, greyed out and with the new boxes checked
        window.addEventListener('pageshow', (e) => {
            if (!e.persisted) return;
            bar.classList.remove('is-loading');
            reset();
        });
    }

    document.addEventListener('DOMContentLoaded', () => {
        document.querySelectorAll('[data-cs-bar]').forEach(initBar);
    });
})();

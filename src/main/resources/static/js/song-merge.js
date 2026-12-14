/*
 * Song detail > More actions > Merge another song.
 * Step 1: search the song to merge in (the source). Step 2: compare both songs and pick, row by row,
 * which value this song (the destination) keeps. Lists (tags, featured artists, gallery, linked songs)
 * can keep either side or both. Merging moves the source's plays and chart rows here and deletes it.
 */
(function () {
    const INHERITED_FIELDS = new Set(['gender', 'ethnicity', 'genre', 'subgenre', 'language']);
    const ICON_ON = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M5 12l5 5L20 7"/></svg>';
    const ICON_OFF = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M18 6L6 18"/><path d="M6 6l12 12"/></svg>';

    let modal, searchInput, results, searchStep, compareStep, backBtn, confirmBtn;
    let destinationId = null;
    let preview = null;
    let fieldChoice = {};
    let listChoice = {};
    let searchTimer = null;
    let searchSeq = 0;

    function esc(value) {
        return String(value == null ? '' : value)
            .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
    }

    function fold(value) {
        return String(value || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase();
    }

    function toast(kind, message) {
        const fn = kind === 'error' ? window.showErrorToast : window.showSuccessToast;
        if (typeof fn === 'function') fn(message); else if (kind === 'error') alert(message);
    }

    function init() {
        modal = document.getElementById('songMergeModal');
        if (!modal) return;
        destinationId = Number(modal.dataset.songId);
        searchInput = document.getElementById('songMergeSearch');
        results = document.getElementById('songMergeResults');
        searchStep = document.getElementById('songMergeSearchStep');
        compareStep = document.getElementById('songMergeCompareStep');
        backBtn = document.getElementById('songMergeBack');
        confirmBtn = document.getElementById('songMergeConfirm');

        searchInput.addEventListener('input', () => {
            clearTimeout(searchTimer);
            searchTimer = setTimeout(runSearch, 200);
        });
        results.addEventListener('click', event => {
            const row = event.target.closest('[data-source-id]');
            if (row) loadPreview(Number(row.dataset.sourceId));
        });
        compareStep.addEventListener('click', onCompareClick);
        modal.addEventListener('click', event => {
            if (event.target === modal) closeSongMerge();
        });
        document.addEventListener('keydown', event => {
            if (event.key === 'Escape' && !modal.hidden) closeSongMerge();
        });
    }

    // ── Step 1: search ──

    function runSearch() {
        const query = searchInput.value.trim();
        if (query.length < 2) {
            results.innerHTML = '';
            return;
        }
        const seq = ++searchSeq;
        const q = encodeURIComponent(query);
        // Two lookups so artist matches never crowd song-name matches out of the limit
        Promise.all([
            fetch('/songs/api/search?song=' + q + '&limit=30').then(response => response.json()),
            fetch('/songs/api/search?artist=' + q + '&limit=15').then(response => response.json())
        ])
            .then(([byName, byArtist]) => {
                const seen = new Set();
                const songs = byName.concat(byArtist).filter(song => !seen.has(song.id) && seen.add(song.id));
                if (seq !== searchSeq) return;
                // Song-name matches first (starts with, then contains), artist-only matches after
                const needle = fold(query);
                const rank = song => {
                    const name = fold(song.name);
                    return name.startsWith(needle) ? 0 : name.includes(needle) ? 1 : 2;
                };
                const candidates = songs
                    .filter(song => song.id !== destinationId)
                    .map((song, index) => ({ song, index, rank: rank(song) }))
                    .sort((a, b) => a.rank - b.rank || a.index - b.index)
                    .map(item => item.song);
                if (candidates.length === 0) {
                    results.innerHTML = '<div class="sm-empty">No songs match "' + esc(query) + '"</div>';
                    return;
                }
                results.innerHTML = candidates.map(song => `
                    <button type="button" class="sm-result" data-source-id="${song.id}">
                        <span class="sm-cover cover-ph-song">${song.coverUrl ? `<img loading="lazy" src="${esc(song.coverUrl)}" alt="" onerror="this.remove()">` : ''}</span>
                        <span class="sm-name">${esc(song.name)}
                            <small>${esc(song.artistName)}${song.albumName ? ' · ' + esc(song.albumName) : ''}</small>
                        </span>
                    </button>`).join('');
            })
            .catch(() => {
                if (seq === searchSeq) results.innerHTML = '<div class="sm-empty">Search failed</div>';
            });
    }

    // ── Step 2: compare ──

    function loadPreview(sourceId) {
        compareStep.innerHTML = '<div class="sm-empty">Loading...</div>';
        showStep('compare');
        fetch('/songs/' + destinationId + '/merge/preview?sourceId=' + sourceId)
            .then(response => response.json().then(body => ({ ok: response.ok, body })))
            .then(({ ok, body }) => {
                if (!ok) throw new Error(body.message || 'Could not compare the songs');
                preview = body;
                setDefaultChoices();
                renderCompare();
            })
            .catch(error => {
                compareStep.innerHTML = '<div class="sm-empty">' + esc(error.message) + '</div>';
                confirmBtn.hidden = true;
            });
    }

    function setDefaultChoices() {
        fieldChoice = {};
        listChoice = {};
        preview.fields.forEach(field => {
            // Keep this song's value, unless it has none and the other song does
            fieldChoice[field.key] = (!field.same && field.destination == null && field.source != null) ? 'source' : 'destination';
        });
        preview.lists.forEach(list => {
            listChoice[list.key] = { destination: true, source: true };
        });
    }

    function songCard(song, isDest) {
        return `
            <div class="sm-song${isDest ? ' is-dest' : ''}">
                <span class="sm-cover cover-ph-song"><img src="${esc(song.coverUrl)}" alt=""${song.coverFallbackUrl ? ` data-fallback="${esc(song.coverFallbackUrl)}"` : ''}
                    onerror="if (this.dataset.fallback) { this.src = this.dataset.fallback; delete this.dataset.fallback; } else { this.remove(); }"></span>
                <span class="sm-name">
                    <span class="sm-cap">${isDest ? 'This song (kept)' : 'Merging in (deleted)'}</span>
                    ${esc(song.name)}
                    <small>${esc(song.artistName)}${song.albumName ? ' · ' + esc(song.albumName) : ''} · ${song.playCount.toLocaleString()} plays</small>
                </span>
            </div>`;
    }

    function fieldValue(field, side) {
        const imageUrl = side === 'destination' ? field.destinationImageUrl : field.sourceImageUrl;
        if (imageUrl) return `<img class="sm-thumb" src="${esc(imageUrl)}" alt="">`;
        const value = field[side];
        if (value == null) return INHERITED_FIELDS.has(field.key) ? 'Inherited' : 'Empty';
        return esc(value);
    }

    function listValue(list, side) {
        const items = list[side];
        if (!items.length) return 'None';
        if (list.key === 'gallery') {
            return items.map(item => `<img class="sm-thumb" loading="lazy" src="${esc(item.imageUrl)}" alt="${esc(item.label)}">`).join('');
        }
        return items.map(item => `<span class="sm-chip">${esc(item.label)}</span>`).join('');
    }

    function option(kind, key, side, html, on, blank) {
        return `
            <button type="button" class="sm-opt${on ? ' is-on' : ''}${blank ? ' is-blank' : ''}" data-kind="${kind}" data-key="${key}" data-side="${side}">
                <span class="sm-mark">${on ? ICON_ON : ICON_OFF}</span>
                <span class="sm-val">${html}</span>
            </button>`;
    }

    function fieldRow(field) {
        const destOn = field.same || fieldChoice[field.key] === 'destination';
        const srcOn = field.same || fieldChoice[field.key] === 'source';
        const destBlank = field.destination == null && !field.destinationImageUrl;
        const srcBlank = field.source == null && !field.sourceImageUrl;
        return `
            <div class="sm-row${field.same ? ' is-same' : ''}">
                <span class="sm-label">${esc(field.label)}${field.same ? '<small>Same on both</small>' : ''}</span>
                ${option('field', field.key, 'destination', fieldValue(field, 'destination'), destOn, destBlank)}
                ${option('field', field.key, 'source', fieldValue(field, 'source'), srcOn, srcBlank)}
            </div>`;
    }

    function listRow(list) {
        const choice = listChoice[list.key];
        const destEmpty = list.destination.length === 0;
        const srcEmpty = list.source.length === 0;
        return `
            <div class="sm-row${list.same ? ' is-same' : ''}">
                <span class="sm-label">${esc(list.label)}<small>${list.same ? 'Same on both' : 'Keep either side or both'}</small></span>
                ${option('list', list.key, 'destination', listValue(list, 'destination'), list.same || (choice.destination && !destEmpty), destEmpty)}
                ${option('list', list.key, 'source', listValue(list, 'source'), list.same || (choice.source && !srcEmpty), srcEmpty)}
            </div>`;
    }

    function renderCompare() {
        const fieldsDiff = preview.fields.filter(field => !field.same);
        const fieldsSame = preview.fields.filter(field => field.same);
        const listsDiff = preview.lists.filter(list => !list.same);
        const listsSame = preview.lists.filter(list => list.same);
        const sameCount = fieldsSame.length + listsSame.length;
        const showSame = compareStep.dataset.showSame === 'true';
        const source = preview.source;

        compareStep.innerHTML = `
            <div class="sm-pair">
                <span class="sm-label">Songs</span>
                ${songCard(preview.destination, true)}
                ${songCard(source, false)}
            </div>
            <div class="sm-summary">
                <b>${source.playCount.toLocaleString()}</b> plays and <b>${preview.sourceChartRows.toLocaleString()}</b> chart rows
                (weekly charts, Billboard, TRL, cuntdown) move to this song. Pick below what else this song keeps.
            </div>
            ${fieldsDiff.length || listsDiff.length ? '<div class="sm-section">Differences</div>' : '<div class="sm-empty">Both songs have the same details.</div>'}
            ${fieldsDiff.map(fieldRow).join('')}
            ${listsDiff.map(listRow).join('')}
            ${sameCount ? `
                <button type="button" class="sm-toggle-same" data-toggle-same>${showSame ? 'Hide' : 'Show'} ${sameCount} matching ${sameCount === 1 ? 'field' : 'fields'}</button>
                <div class="sm-same-rows"${showSame ? '' : ' hidden'}>
                    <div class="sm-section">Same on both</div>
                    ${fieldsSame.map(fieldRow).join('')}
                    ${listsSame.map(listRow).join('')}
                </div>` : ''}`;
        confirmBtn.hidden = false;
        confirmBtn.disabled = false;
    }

    function onCompareClick(event) {
        if (event.target.closest('[data-toggle-same]')) {
            compareStep.dataset.showSame = compareStep.dataset.showSame === 'true' ? 'false' : 'true';
            renderCompare();
            return;
        }
        const opt = event.target.closest('.sm-opt');
        if (!opt || opt.closest('.sm-row.is-same')) return;
        const { kind, key, side } = opt.dataset;
        if (kind === 'field') {
            fieldChoice[key] = side;
        } else {
            const list = preview.lists.find(item => item.key === key);
            if (list[side].length === 0) return;
            listChoice[key][side] = !listChoice[key][side];
        }
        renderCompare();
    }

    // ── Merge ──

    function confirmSongMerge() {
        if (!preview) return;
        const source = preview.source;
        const message = 'Merge "' + source.name + '" (' + source.artistName + ') into this song?\n\n'
            + source.playCount.toLocaleString() + ' plays and ' + preview.sourceChartRows.toLocaleString()
            + ' chart rows move here, the picked details are copied, and "' + source.name + '" is deleted.\n\n'
            + 'This cannot be undone.';
        if (!confirm(message)) return;

        const payload = {
            sourceId: source.id,
            sourceFields: preview.fields.filter(field => !field.same && fieldChoice[field.key] === 'source').map(field => field.key),
            lists: listChoice
        };
        confirmBtn.disabled = true;
        confirmBtn.textContent = 'Merging...';
        fetch('/songs/' + destinationId + '/merge', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload)
        })
            .then(response => response.json().then(body => ({ ok: response.ok, body })))
            .then(({ ok, body }) => {
                if (!ok) throw new Error(body.message || 'Merge failed');
                const pending = body.chartsPendingRegeneration || 0;
                const review = body.periodChartsToReview || 0;
                toast('success', 'Merged: ' + body.movedPlays.toLocaleString() + ' plays moved'
                    + (pending ? '. ' + pending + ' weekly ' + (pending === 1 ? 'chart needs' : 'charts need') + ' regenerating' : '')
                    + (review ? '. ' + review + ' seasonal / yearly ' + (review === 1 ? 'chart needs' : 'charts need') + ' review' : ''));
                setTimeout(() => window.location.reload(), 600);
            })
            .catch(error => {
                toast('error', error.message || 'Merge failed');
                confirmBtn.disabled = false;
                confirmBtn.textContent = 'Merge';
            });
    }

    // ── Open / close ──

    function showStep(step) {
        searchStep.hidden = step !== 'search';
        compareStep.hidden = step !== 'compare';
        backBtn.hidden = step !== 'compare';
        confirmBtn.hidden = true;
    }

    function openSongMerge() {
        if (!modal) return;
        preview = null;
        compareStep.dataset.showSame = 'false';
        showStep('search');
        modal.hidden = false;
        document.body.style.overflow = 'hidden';
        searchInput.focus();
        searchInput.select();
    }

    function closeSongMerge() {
        if (!modal) return;
        modal.hidden = true;
        document.body.style.overflow = '';
    }

    function songMergeBackToSearch() {
        preview = null;
        showStep('search');
        searchInput.focus();
    }

    window.openSongMerge = openSongMerge;
    window.closeSongMerge = closeSongMerge;
    window.songMergeBackToSearch = songMergeBackToSearch;
    window.confirmSongMerge = confirmSongMerge;

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', init);
    } else {
        init();
    }
})();

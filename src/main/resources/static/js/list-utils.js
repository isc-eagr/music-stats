/**
 * Common List Page Utilities
 * Shared JavaScript functions for list pages (pagination, filters, etc.)
 */

if (window.matchMedia && window.matchMedia('(max-width: 768px)').matches) {
    document.documentElement.classList.add('mobile-sort-init-pending');
}

function setMobileSortReadyState() {
    document.documentElement.classList.remove('mobile-sort-init-pending');
    document.documentElement.classList.add('mobile-sort-init-ready');
}

/**
 * Navigate to a specific page number.
 * Updates the 'page' URL parameter and reloads.
 * @param {number} pageNum - The zero-based page number to navigate to
 */
function goToPage(pageNum) {
    const url = new URL(window.location);
    url.searchParams.set('page', pageNum);
    window.location.href = url.toString();
}

/**
 * Remove a filter group from the URL and reload.
 * Handles both single parameters and mode suffixes.
 * @param {string} paramName - The base parameter name to remove (e.g., 'genre', 'ethnicity')
 */
function removeFilterGroup(paramName) {
    const url = new URL(window.location);
    url.searchParams.delete(paramName);
    url.searchParams.delete(paramName + 'Mode');
    // Reset to page 0 when filters change
    url.searchParams.set('page', '0');
    window.location.href = url.toString();
}

/**
 * Clear all filters from the URL and reload.
 * Preserves sortby, sortdir, and perpage parameters.
 */
function clearAllFilters() {
    const url = new URL(window.location);
    const sortBy = url.searchParams.get('sortby');
    const sortDir = url.searchParams.get('sortdir');
    const sortBy2 = url.searchParams.get('sortby2');
    const sortDir2 = url.searchParams.get('sortdir2');
    const sortBy3 = url.searchParams.get('sortby3');
    const sortDir3 = url.searchParams.get('sortdir3');
    const perPage = url.searchParams.get('perpage');
    
    // Clear all search params
    url.search = '';
    
    // Restore sort/pagination preferences
    if (sortBy) url.searchParams.set('sortby', sortBy);
    if (sortDir) url.searchParams.set('sortdir', sortDir);
    if (sortBy2) {
        url.searchParams.set('sortby2', sortBy2);
        if (sortDir2) url.searchParams.set('sortdir2', sortDir2);
    }
    if (sortBy3) {
        url.searchParams.set('sortby3', sortBy3);
        if (sortDir3) url.searchParams.set('sortdir3', sortDir3);
    }
    if (perPage) url.searchParams.set('perpage', perPage);
    url.searchParams.set('page', '0');
    
    window.location.href = url.toString();
}

const SAVED_FILTERS_API_URL = '/api/saved-filters';

function getSavedFilterPageKey(widget) {
    const explicitKey = widget && widget.dataset.savedFilterKey;
    if (explicitKey) {
        return explicitKey;
    }

    return window.location.pathname.replace(/\/$/, '') || '/';
}

function normalizeSavedFilterQuery(search) {
    const params = search instanceof URLSearchParams ? new URLSearchParams(search) : new URLSearchParams(search || '');
    params.delete('page');

    const entries = Array.from(params.entries())
        .filter(entry => entry[1] !== null && entry[1] !== undefined && entry[1] !== '')
        .sort((left, right) => {
            const keyCompare = left[0].localeCompare(right[0]);
            return keyCompare !== 0 ? keyCompare : left[1].localeCompare(right[1]);
        });

    const normalizedParams = new URLSearchParams();
    entries.forEach(entry => normalizedParams.append(entry[0], entry[1]));
    return normalizedParams.toString();
}

function getCurrentSavedFilterQuery() {
    return normalizeSavedFilterQuery(window.location.search);
}

function setSavedFilterStatus(widget, message) {
    const status = widget.querySelector('.saved-filter-status');
    if (!status) {
        return;
    }

    status.textContent = message || '';
    if (message) {
        window.setTimeout(() => {
            if (status.textContent === message) {
                status.textContent = '';
            }
        }, 2500);
    }
}

function getSavedFilterApiUrl(widget) {
    const url = new URL(SAVED_FILTERS_API_URL, window.location.origin);
    url.searchParams.set('pageKey', getSavedFilterPageKey(widget));
    return url;
}

function setSavedFilterBusy(widget, isBusy) {
    widget.querySelectorAll('.saved-filters-panel input, .saved-filters-panel button').forEach(element => {
        element.disabled = isBusy;
    });
}

async function loadSavedFilters(widget) {
    try {
        const response = await fetch(getSavedFilterApiUrl(widget).toString(), { headers: { 'Accept': 'application/json' } });
        if (!response.ok) {
            throw new Error('Could not load saved filters.');
        }
        const filters = await response.json();
        renderSavedFilters(widget, Array.isArray(filters) ? filters : []);
    } catch (error) {
        renderSavedFilters(widget, []);
        setSavedFilterStatus(widget, 'Saved filters unavailable.');
    }
}

/** One row per saved filter: its name is a link that applies it, with a delete button beside it. */
function renderSavedFilters(widget, filters) {
    const list = widget.querySelector('.saved-filter-list');
    const currentQuery = getCurrentSavedFilterQuery();
    let activeName = '';

    list.replaceChildren(...filters.sort((left, right) => left.name.localeCompare(right.name)).map(filter => {
        const row = document.createElement('li');
        row.className = 'saved-filter-row';

        const link = document.createElement('a');
        link.className = 'saved-filter-link';
        link.href = window.location.pathname + (filter.query ? '?' + filter.query : '');
        link.textContent = filter.name;
        link.title = filter.name;
        if (filter.query === currentQuery) {
            link.setAttribute('aria-current', 'true');
            activeName = filter.name;
        }

        const remove = document.createElement('button');
        remove.type = 'button';
        remove.className = 'saved-filter-icon-btn saved-filter-delete';
        remove.title = 'Delete';
        remove.setAttribute('aria-label', 'Delete saved filter ' + filter.name);
        remove.innerHTML = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M4 7h16M10 11v6M14 11v6M6 7l1 13h10l1-13M9 7V4h6v3"/></svg>';
        remove.addEventListener('click', () => deleteSavedFilter(widget, filter.name));

        row.append(link, remove);
        return row;
    }));

    if (!filters.length) {
        const empty = document.createElement('li');
        empty.className = 'saved-filter-empty';
        empty.textContent = 'None saved yet';
        list.append(empty);
    }

    // The collapsed button names the saved filter the page is showing, if any
    const toggle = widget.querySelector('.saved-filters-toggle');
    const toggleLabel = widget.querySelector('.saved-filters-toggle-label');
    if (toggle && toggleLabel) {
        toggleLabel.textContent = activeName || 'Saved';
        toggle.classList.toggle('is-active', !!activeName);
        toggle.title = activeName ? 'Saved filter: ' + activeName : 'Saved filters';
    }
}

function setSavedFiltersOpen(widget, open) {
    const toggle = widget.querySelector('.saved-filters-toggle');
    const panel = widget.querySelector('.saved-filters-panel');
    if (!toggle || !panel) {
        return;
    }
    panel.hidden = !open;
    toggle.setAttribute('aria-expanded', open ? 'true' : 'false');
    widget.classList.toggle('is-open', open);
}

// Inline onclick on the Saved button, so it opens while the page is still loading
// (the rest of the widget is wired on DOMContentLoaded and fills in once it runs)
function toggleSavedFilters(toggle) {
    const widget = toggle.closest('[data-saved-filter-widget]');
    if (widget) {
        setSavedFiltersOpen(widget, !widget.classList.contains('is-open'));
    }
}

// Outside click and Esc close any open Saved popover; registered at script load, not on DOMContentLoaded
document.addEventListener('click', event => {
    document.querySelectorAll('[data-saved-filter-widget].is-open').forEach(widget => {
        if (!widget.contains(event.target)) {
            setSavedFiltersOpen(widget, false);
        }
    });
});

document.addEventListener('keydown', event => {
    if (event.key !== 'Escape') {
        return;
    }
    document.querySelectorAll('[data-saved-filter-widget].is-open').forEach(widget => {
        setSavedFiltersOpen(widget, false);
        const toggle = widget.querySelector('.saved-filters-toggle');
        if (toggle && widget.contains(document.activeElement)) {
            toggle.focus();
        }
    });
});

async function saveCurrentFilter(widget) {
    const nameInput = widget.querySelector('.saved-filter-name');
    const name = nameInput.value.trim();

    if (!name) {
        setSavedFilterStatus(widget, 'Name the filter first.');
        nameInput.focus();
        return;
    }

    const query = getCurrentSavedFilterQuery();
    if (!query && !window.confirm('Save an empty filter set?')) {
        return;
    }

    setSavedFilterBusy(widget, true);
    try {
        const response = await fetch(SAVED_FILTERS_API_URL, {
            method: 'POST',
            headers: {
                'Accept': 'application/json',
                'Content-Type': 'application/json'
            },
            body: JSON.stringify({ pageKey: getSavedFilterPageKey(widget), name: name, query: query })
        });
        if (!response.ok) {
            throw new Error('Could not save filter.');
        }
        nameInput.value = '';
        await loadSavedFilters(widget);
        setSavedFilterStatus(widget, 'Saved.');
    } catch (error) {
        setSavedFilterStatus(widget, 'Could not save.');
    } finally {
        setSavedFilterBusy(widget, false);
    }
}

async function deleteSavedFilter(widget, name) {
    if (!window.confirm('Delete saved filter "' + name + '"?')) {
        return;
    }

    setSavedFilterBusy(widget, true);
    try {
        const url = getSavedFilterApiUrl(widget);
        url.searchParams.set('name', name);
        const response = await fetch(url.toString(), {
            method: 'DELETE',
            headers: { 'Accept': 'application/json' }
        });
        if (!response.ok) {
            throw new Error('Could not delete filter.');
        }
        await loadSavedFilters(widget);
        setSavedFilterStatus(widget, 'Deleted.');
    } catch (error) {
        setSavedFilterStatus(widget, 'Could not delete.');
    } finally {
        setSavedFilterBusy(widget, false);
    }
}

function initSavedFilters() {
    document.querySelectorAll('[data-saved-filter-widget]').forEach(widget => {
        if (widget.dataset.savedFilterInitialized === 'true') {
            return;
        }

        const saveButton = widget.querySelector('.saved-filter-save');
        const nameInput = widget.querySelector('.saved-filter-name');

        saveButton.addEventListener('click', () => saveCurrentFilter(widget));
        nameInput.addEventListener('keydown', event => {
            if (event.key === 'Enter') {
                event.preventDefault();
                saveCurrentFilter(widget);
            }
        });

        widget.dataset.savedFilterInitialized = 'true';
        loadSavedFilters(widget);
    });
}

function ensureHiddenInput(form, name) {
    let input = form.querySelector(`input[type="hidden"][name="${name}"]`);
    if (!input) {
        input = document.createElement('input');
        input.type = 'hidden';
        input.name = name;
        form.appendChild(input);
    }
    return input;
}

function parseListDate(value) {
    if (!value || typeof value !== 'string') {
        return null;
    }

    const trimmed = value.trim();
    let match = trimmed.match(/^(\d{4})-(\d{2})-(\d{2})$/);
    if (match) {
        return new Date(parseInt(match[1], 10), parseInt(match[2], 10) - 1, parseInt(match[3], 10));
    }

    match = trimmed.match(/^(\d{1,2})\/(\d{1,2})\/(\d{4})$/);
    if (match) {
        return new Date(parseInt(match[3], 10), parseInt(match[2], 10) - 1, parseInt(match[1], 10));
    }

    return null;
}

function formatListDate(date) {
    if (!(date instanceof Date) || isNaN(date.getTime())) {
        return '';
    }

    const day = String(date.getDate()).padStart(2, '0');
    const month = String(date.getMonth() + 1).padStart(2, '0');
    return day + '/' + month + '/' + date.getFullYear();
}

function getListDatePickerConfig(overrides) {
    return Object.assign({
        dateFormat: 'd/m/Y',
        allowInput: true,
        theme: 'dark',
        parseDate: function(dateStr) {
            return parseListDate(dateStr);
        },
        formatDate: function(date) {
            return formatListDate(date);
        }
    }, overrides || {});
}

function getSortParamName(level) {
    return level === 1 ? 'sortby' : 'sortby' + level;
}

function getSortDirParamName(level) {
    return level === 1 ? 'sortdir' : 'sortdir' + level;
}

function generateRandomSortSeed() {
    return String(Math.floor(Math.random() * 2147483647) + 1);
}

function hasRandomSortParam(searchParams) {
    return [1, 2, 3].some(function(level) {
        return searchParams.get(getSortParamName(level)) === 'random';
    });
}

function syncRandomSeedParam(url, options) {
    const shouldRefresh = options && options.refresh === true;
    if (hasRandomSortParam(url.searchParams)) {
        if (shouldRefresh || !url.searchParams.get('randomSeed')) {
            url.searchParams.set('randomSeed', generateRandomSortSeed());
        }
    } else {
        url.searchParams.delete('randomSeed');
    }
}

window.syncRandomSeedParam = syncRandomSeedParam;

function preserveRandomSeedOnLinks() {
    const currentUrl = new URL(window.location.href);
    const currentSeed = currentUrl.searchParams.get('randomSeed');
    document.querySelectorAll('a[href]').forEach(function(link) {
        let linkUrl;
        try {
            linkUrl = new URL(link.getAttribute('href'), window.location.origin);
        } catch (error) {
            return;
        }
        if (linkUrl.origin !== window.location.origin) {
            return;
        }
        if (hasRandomSortParam(linkUrl.searchParams)) {
            if (currentSeed) {
                linkUrl.searchParams.set('randomSeed', currentSeed);
            } else {
                syncRandomSeedParam(linkUrl);
            }
            link.href = linkUrl.toString();
        } else {
            linkUrl.searchParams.delete('randomSeed');
            link.href = linkUrl.toString();
        }
    });
}

function getSortSelectId(level) {
    return level === 1 ? 'sortBySelect' : 'sortBySelect' + level;
}

function getSortButtonId(level) {
    return level === 1 ? 'sortDirBtn' : 'sortDirBtn' + level;
}

function updateSortButton(level, direction) {
    const button = document.getElementById(getSortButtonId(level));
    if (!button) {
        return;
    }

    const normalizedDirection = direction === 'desc' ? 'desc' : 'asc';
    button.title = normalizedDirection === 'desc'
        ? 'Descending (click to change)'
        : 'Ascending (click to change)';
    button.innerHTML = normalizedDirection === 'desc' ? '<span>↓</span>' : '<span>↑</span>';
}

function initializeAdditionalSortSelects() {
    const primarySelect = document.getElementById('sortBySelect');
    if (!primarySelect) {
        return;
    }

    [2, 3].forEach(function(level) {
        const select = document.getElementById(getSortSelectId(level));
        if (!select || select.dataset.initialized === 'true') {
            return;
        }

        const selectedValue = select.dataset.selectedSort || '';
        const placeholder = document.createElement('option');
        placeholder.value = '';
        placeholder.textContent = 'Then by...';
        select.appendChild(placeholder);

        Array.from(primarySelect.options).forEach(function(option) {
            const clone = option.cloneNode(true);
            select.appendChild(clone);
        });

        select.value = selectedValue;
        select.dataset.initialized = 'true';
    });

    [1, 2, 3].forEach(function(level) {
        updateSortButton(level, currentListSortDirection(level));
    });
}

function isCompactMobileSortViewport() {
    return window.matchMedia('(max-width: 768px)').matches;
}

function getSortRows(panel) {
    return Array.from(panel.querySelectorAll('.toolbar-sort-row'));
}

function getSortLevelFromRow(row, fallbackLevel) {
    const select = row.querySelector('select[id^="sortBySelect"]');
    if (select) {
        const match = select.id.match(/sortBySelect(\d+)?$/);
        if (match) {
            return match[1] ? parseInt(match[1], 10) : 1;
        }
    }
    return fallbackLevel;
}

function getSortDirectionForLevel(level) {
    const currentUrl = new URL(window.location.href);
    return currentUrl.searchParams.get(getSortDirParamName(level)) === 'desc' ? 'desc' : 'asc';
}

function getSortOptionText(select) {
    if (!select) {
        return '';
    }

    const selectedOption = select.options[select.selectedIndex];
    return selectedOption ? selectedOption.textContent.trim() : '';
}

function buildMobileSortSummary(panel) {
    const fragments = getSortRows(panel).map(function(row, index) {
        const select = row.querySelector('select');
        if (!select) {
            return '';
        }

        if (index > 0 && !select.value) {
            return '';
        }

        const optionText = getSortOptionText(select);
        if (!optionText) {
            return '';
        }

        const level = getSortLevelFromRow(row, index + 1);
        const direction = getSortDirectionForLevel(level) === 'desc' ? '↓' : '↑';
        return optionText + ' ' + direction;
    }).filter(Boolean);

    return fragments.length ? fragments.join(', ') : 'No sort';
}

function createMobileSortActionButton(text, onClick) {
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'toolbar-sort-mobile-add-btn';
    button.textContent = text;
    button.addEventListener('click', onClick);
    return button;
}

function updateMobileSortPanel(panel) {
    const summaryButton = panel.querySelector('.toolbar-sort-mobile-summary');
    const summaryValue = panel.querySelector('.toolbar-sort-mobile-summary-value');
    const additions = panel.querySelector('.toolbar-sort-mobile-additions');
    const isExpanded = panel.dataset.mobileSortExpanded === 'true';
    const rows = getSortRows(panel);

    if (summaryButton) {
        summaryButton.setAttribute('aria-expanded', isExpanded ? 'true' : 'false');
    }
    if (summaryValue) {
        summaryValue.textContent = buildMobileSortSummary(panel);
    }

    rows.forEach(function(row, index) {
        if (index === 0) {
            row.classList.remove('mobile-sort-row-hidden');
            return;
        }

        const select = row.querySelector('select');
        const hasValue = Boolean(select && select.value);
        const isRevealed = row.dataset.mobileSortRevealed === 'true';
        row.classList.toggle('mobile-sort-row-hidden', !hasValue && !isRevealed);
    });

    if (!additions) {
        return;
    }

    additions.innerHTML = '';

    if (rows.length > 1) {
        const secondaryRow = rows[1];
        const secondarySelect = secondaryRow.querySelector('select');
        const secondaryVisible = !secondaryRow.classList.contains('mobile-sort-row-hidden');
        const secondaryHasValue = Boolean(secondarySelect && secondarySelect.value);

        if (!secondaryVisible) {
            additions.appendChild(createMobileSortActionButton('Add secondary sort', function() {
                secondaryRow.dataset.mobileSortRevealed = 'true';
                updateMobileSortPanel(panel);
            }));
        }

        if (rows.length > 2) {
            const tertiaryRow = rows[2];
            const tertiaryVisible = !tertiaryRow.classList.contains('mobile-sort-row-hidden');

            if (secondaryHasValue && !tertiaryVisible) {
                additions.appendChild(createMobileSortActionButton('Add tertiary sort', function() {
                    tertiaryRow.dataset.mobileSortRevealed = 'true';
                    updateMobileSortPanel(panel);
                }));
            }
        }
    }

    additions.hidden = additions.childElementCount === 0;
}

function initializeMobileSortPanels() {
    document.querySelectorAll('.toolbar-sort-panel').forEach(function(panel) {
        if (panel.dataset.mobileSortEnhanced === 'true') {
            updateMobileSortPanel(panel);
            return;
        }

        const sortList = panel.querySelector('.toolbar-sort-list');
        if (!sortList) {
            return;
        }

        const summaryButton = document.createElement('button');
        summaryButton.type = 'button';
        summaryButton.className = 'toolbar-sort-mobile-summary';
        summaryButton.setAttribute('aria-expanded', 'false');
        summaryButton.innerHTML = '<span class="toolbar-sort-mobile-summary-label">Sort</span>' +
            '<span class="toolbar-sort-mobile-summary-value"></span>' +
            '<span class="toolbar-sort-mobile-summary-chevron" aria-hidden="true"></span>';
        summaryButton.addEventListener('click', function() {
            if (!isCompactMobileSortViewport()) {
                return;
            }

            panel.dataset.mobileSortExpanded = panel.dataset.mobileSortExpanded === 'true' ? 'false' : 'true';
            panel.classList.toggle('mobile-sort-expanded', panel.dataset.mobileSortExpanded === 'true');
            updateMobileSortPanel(panel);
        });

        panel.insertBefore(summaryButton, sortList);

        const additions = document.createElement('div');
        additions.className = 'toolbar-sort-mobile-additions';
        panel.appendChild(additions);

        getSortRows(panel).forEach(function(row, index) {
            if (index === 0) {
                row.dataset.mobileSortRevealed = 'true';
                return;
            }

            const select = row.querySelector('select');
            row.dataset.mobileSortRevealed = select && select.value ? 'true' : 'false';
        });

        panel.dataset.mobileSortEnhanced = 'true';
        panel.classList.add('mobile-sort-enhanced');
        panel.dataset.mobileSortExpanded = 'false';
        panel.classList.remove('mobile-sort-expanded');
        updateMobileSortPanel(panel);
    });

    setMobileSortReadyState();
}

function initializeMobileToolbarActions() {
    const isMobile = window.matchMedia('(max-width: 768px)').matches;
    const navContainer = document.querySelector('.app-nav-container');
    let navActions = document.getElementById('mobilePageActions');

    if (!navActions && navContainer) {
        navActions = document.createElement('div');
        navActions.id = 'mobilePageActions';
        navActions.hidden = true;
        navContainer.appendChild(navActions);
    }

    document.querySelectorAll('.catalog-toolbar').forEach(function(toolbar) {
        const actions = toolbar.querySelector('.catalog-toolbar-actions');
        const searchRow = toolbar.querySelector('.catalog-toolbar-search-row');
        if (!actions) {
            return;
        }

        // Remembered on the toolbar: once stashed in the mobile nav they are no longer inside it,
        // and widening the window past 768px has to bring them back.
        const filterButton = toolbar.mobileFilterButton || toolbar.querySelector('.filter-toggle');
        const primaryAction = toolbar.mobilePrimaryAction || actions.querySelector('.toolbar-btn-primary');
        toolbar.mobileFilterButton = filterButton;
        toolbar.mobilePrimaryAction = primaryAction;

        let anchor = toolbar.querySelector('.mobile-filter-toggle-anchor');
        if (filterButton && searchRow && !anchor) {
            anchor = document.createElement('span');
            anchor.className = 'mobile-filter-toggle-anchor';
            anchor.hidden = true;
            searchRow.insertBefore(anchor, filterButton);
        }

        let actionAnchor = toolbar.querySelector('.mobile-primary-action-anchor');
        if (primaryAction && !actionAnchor) {
            actionAnchor = document.createElement('span');
            actionAnchor.className = 'mobile-primary-action-anchor';
            actionAnchor.hidden = true;
            actions.insertBefore(actionAnchor, primaryAction);
        }

        if (isMobile && navActions) {
            if (filterButton && filterButton.parentElement !== navActions) {
                navActions.appendChild(filterButton);
            }

            if (primaryAction && primaryAction.parentElement !== navActions) {
                navActions.appendChild(primaryAction);
            }

            navActions.hidden = navActions.childElementCount === 0;
            actions.classList.add('mobile-actions-stashed');
            return;
        }

        actions.classList.remove('mobile-actions-stashed');

        if (primaryAction && actionAnchor && (primaryAction.parentElement !== actions || primaryAction.previousElementSibling !== actionAnchor)) {
            actionAnchor.insertAdjacentElement('afterend', primaryAction);
        }

        if (filterButton && searchRow && anchor && (filterButton.parentElement !== searchRow || filterButton.previousElementSibling !== anchor)) {
            anchor.insertAdjacentElement('afterend', filterButton);
        }
    });

    if (navActions && !isMobile) {
        navActions.hidden = true;
    }
}

function changeListSort(level, sortValue) {
    const url = new URL(window.location.href);
    const sortParam = getSortParamName(level);
    const dirParam = getSortDirParamName(level);

    if (sortValue) {
        url.searchParams.set(sortParam, sortValue);
        if (!url.searchParams.get(dirParam)) {
            url.searchParams.set(dirParam, 'asc');
        }
    } else {
        url.searchParams.delete(sortParam);
        url.searchParams.delete(dirParam);
    }

    syncRandomSeedParam(url, { refresh: sortValue === 'random' });
    url.searchParams.set('page', '0');
    window.location.href = url.toString();
}

// The URL's sortdir, else the direction the page was rendered with (a list whose default sort is descending
// renders its button as Descending without any sortdir in the URL).
function currentListSortDirection(level) {
    const fromUrl = new URL(window.location.href).searchParams.get(getSortDirParamName(level));
    if (fromUrl === 'asc' || fromUrl === 'desc') return fromUrl;
    const button = document.getElementById(getSortButtonId(level));
    return button && /^Descending/.test(button.title || '') ? 'desc' : 'asc';
}

function toggleListSortDirection(level) {
    const url = new URL(window.location.href);
    const sortParam = getSortParamName(level);
    const dirParam = getSortDirParamName(level);

    if (!url.searchParams.get(sortParam)) {
        const select = document.getElementById(getSortSelectId(level));
        if (!select || !select.value) {
            return;
        }
        url.searchParams.set(sortParam, select.value);
    }

    const currentDir = currentListSortDirection(level);
    url.searchParams.set(dirParam, currentDir === 'asc' ? 'desc' : 'asc');
    syncRandomSeedParam(url);
    url.searchParams.set('page', '0');
    window.location.href = url.toString();
}

function buildSortOnlyUrl(basePath) {
    const url = new URL(basePath, window.location.origin);
    const currentUrl = new URL(window.location.href);

    [1, 2, 3].forEach(function(level) {
        const sortParam = getSortParamName(level);
        const dirParam = getSortDirParamName(level);
        const sortValue = currentUrl.searchParams.get(sortParam);
        const dirValue = currentUrl.searchParams.get(dirParam);
        if (sortValue) {
            url.searchParams.set(sortParam, sortValue);
            if (dirValue) {
                url.searchParams.set(dirParam, dirValue);
            }
        }
    });

    syncRandomSeedParam(url);
    return url.toString();
}

function hasMeaningfulFilterValue(nameToValues, baseName) {
    if (nameToValues.has(baseName)) {
        return true;
    }

    const relatedSuffixes = ['Min', 'Max', 'From', 'To', 'Years', 'Weeks', 'Seasons'];
    return relatedSuffixes.some(function(suffix) {
        return nameToValues.has(baseName + suffix);
    });
}

function buildCleanFilterParams(form) {
    const rawEntries = Array.from(new FormData(form).entries()).map(function(entry) {
        const value = typeof entry[1] === 'string' ? entry[1].trim() : entry[1];
        return [entry[0], value];
    }).filter(function(entry) {
        return !(typeof entry[1] === 'string' && entry[1] === '');
    });

    const nameToValues = new Map();
    rawEntries.forEach(function(entry) {
        const name = entry[0];
        if (!nameToValues.has(name)) {
            nameToValues.set(name, []);
        }
        nameToValues.get(name).push(entry[1]);
    });

    const params = new URLSearchParams();
    rawEntries.forEach(function(entry) {
        const name = entry[0];
        const value = entry[1];

        if (name.endsWith('Mode')) {
            const baseName = name.slice(0, -4);
            const keepsItself = value === 'isnull' || value === 'isnotnull';
            if (!keepsItself && !hasMeaningfulFilterValue(nameToValues, baseName)) {
                return;
            }
        }

        if (name === 'page' && value === '0') {
            return;
        }

        if ((name === 'sortdir2' && !nameToValues.has('sortby2')) ||
                (name === 'sortdir3' && !nameToValues.has('sortby3'))) {
            return;
        }

        params.append(name, value);
    });

    return params;
}

/** "First N" limit of the Artists / Albums / Songs lists: a positive whole number sets top, anything else clears it. */
function buildListLimitUrl(href, rawValue) {
    const url = new URL(href);
    const value = parseInt(String(rawValue || '').trim(), 10);
    if (value > 0) {
        url.searchParams.set('top', String(Math.min(value, 10000)));
    } else {
        url.searchParams.delete('top');
    }
    url.searchParams.delete('page');
    return url;
}

window.applyListLimit = function(rawValue) {
    const url = buildListLimitUrl(window.location.href, rawValue);
    if (url.href !== window.location.href) {
        window.location.href = url.toString();
    }
};

function preserveListStateOnFilterSubmit(form) {
    if (!form || form.dataset.listStateBound === 'true') {
        return;
    }

    form.dataset.listStateBound = 'true';
    form.addEventListener('submit', function(event) {
        const url = new URL(window.location.href);
        const perPageInput = ensureHiddenInput(form, 'perpage');
        const pageInput = ensureHiddenInput(form, 'page');
        const pageSizeInput = document.getElementById('pageSizeInput');

        [1, 2, 3].forEach(function(level) {
            const sortParam = getSortParamName(level);
            const dirParam = getSortDirParamName(level);
            const sortInput = ensureHiddenInput(form, sortParam);
            const dirInput = ensureHiddenInput(form, dirParam);
            const sortSelect = document.getElementById(getSortSelectId(level));

            sortInput.value = sortSelect ? sortSelect.value : (url.searchParams.get(sortParam) || sortInput.value || '');
            dirInput.value = sortInput.value ? (url.searchParams.get(dirParam) || dirInput.value || 'asc') : '';
        });
        perPageInput.value = pageSizeInput ? pageSizeInput.value : (url.searchParams.get('perpage') || perPageInput.value || '');
        pageInput.value = '0';

        ['view', 'tab', 'periodLabel', 'top'].forEach(function(paramName) {
            const currentValue = url.searchParams.get(paramName);
            if (currentValue) {
                ensureHiddenInput(form, paramName).value = currentValue;
            }
        });

        if ((form.getAttribute('method') || 'get').toLowerCase() !== 'get') {
            return;
        }

        event.preventDefault();
        const destination = new URL(form.getAttribute('action') || window.location.pathname, window.location.origin);
        destination.search = buildCleanFilterParams(form).toString();
        syncRandomSeedParam(destination);
        window.location.href = destination.toString();
    });
}

function submitFilterForm(formOrId) {
    const form = typeof formOrId === 'string'
        ? document.getElementById(formOrId)
        : formOrId;
    if (!form) {
        return;
    }

    if (typeof form.requestSubmit === 'function') {
        form.requestSubmit();
        return;
    }

    const destination = new URL(form.getAttribute('action') || window.location.pathname, window.location.origin);
    destination.search = buildCleanFilterParams(form).toString();
    syncRandomSeedParam(destination);
    window.location.href = destination.toString();
}

/**
 * Format seconds to a human-readable time string (hh:mm:ss with optional leading parts).
 * Examples: 4 -> "4", 107 -> "1:47", 3661 -> "1:01:01"
 * @param {number} totalSeconds - Total duration in seconds
 * @returns {string} Formatted time string
 */
function formatLengthFilter(totalSeconds) {
    if (totalSeconds == null || totalSeconds < 0) return '';
    totalSeconds = Math.floor(totalSeconds);
    if (totalSeconds === 0) return '0';
    const hours = Math.floor(totalSeconds / 3600);
    const minutes = Math.floor((totalSeconds % 3600) / 60);
    const seconds = totalSeconds % 60;
    if (hours > 0) {
        return hours + ':' + (minutes < 10 ? '0' : '') + minutes + ':' + (seconds < 10 ? '0' : '') + seconds;
    } else if (minutes > 0) {
        return minutes + ':' + (seconds < 10 ? '0' : '') + seconds;
    } else {
        return '' + seconds;
    }
}

/**
 * Parse a time string (hh:mm:ss, mm:ss, or ss) to total seconds.
 * Accepts formats: "4" (4 sec), "1:47" (1 min 47 sec), "1:01:01" (1 hr 1 min 1 sec).
 * Non-significant zeros are optional (e.g., "1:47" instead of "01:47").
 * @param {string} str - The time string to parse
 * @returns {number|null} Total seconds, or null if invalid
 */
function parseLengthFilter(str) {
    if (!str || str.trim() === '') return null;
    str = str.trim();
    const parts = str.split(':');
    if (parts.length > 3) return null;
    for (let i = 0; i < parts.length; i++) {
        if (!/^\d+$/.test(parts[i])) return null;
    }
    if (parts.length === 1) {
        return parseInt(parts[0], 10);
    } else if (parts.length === 2) {
        return parseInt(parts[0], 10) * 60 + parseInt(parts[1], 10);
    } else {
        return parseInt(parts[0], 10) * 3600 + parseInt(parts[1], 10) * 60 + parseInt(parts[2], 10);
    }
}

/**
 * Initialize length filter inputs with display formatting.
 * Converts hidden second values to hh:mm:ss display in text inputs,
 * and converts back to seconds on form submit.
 * @param {string} formId - The form element ID
 */
function initLengthFilter(formId) {
    const form = document.getElementById(formId);
    if (!form) return;
    const minHidden = form.querySelector('input[name="lengthMin"]');
    const maxHidden = form.querySelector('input[name="lengthMax"]');
    const minDisplay = document.getElementById('lengthMinDisplay');
    const maxDisplay = document.getElementById('lengthMaxDisplay');
    if (!minDisplay || !maxDisplay) return;

    // On page load, format seconds to display
    if (minHidden && minHidden.value) {
        minDisplay.value = formatLengthFilter(parseInt(minHidden.value, 10));
    }
    if (maxHidden && maxHidden.value) {
        maxDisplay.value = formatLengthFilter(parseInt(maxHidden.value, 10));
    }

    // On form submit, convert display to seconds
    form.addEventListener('submit', function() {
        if (minDisplay.value.trim()) {
            const parsed = parseLengthFilter(minDisplay.value);
            if (parsed !== null && minHidden) minHidden.value = parsed;
        } else {
            if (minHidden) minHidden.value = '';
        }
        if (maxDisplay.value.trim()) {
            const parsed = parseLengthFilter(maxDisplay.value);
            if (parsed !== null && maxHidden) maxHidden.value = parsed;
        } else {
            if (maxHidden) maxHidden.value = '';
        }
    });
}

/**
 * Debounce a function to limit how often it can be called.
 * @param {Function} func - The function to debounce
 * @param {number} wait - The wait time in milliseconds
 * @returns {Function} The debounced function
 */
function debounce(func, wait) {
    let timeout;
    return function executedFunction(...args) {
        const later = () => {
            clearTimeout(timeout);
            func(...args);
        };
        clearTimeout(timeout);
        timeout = setTimeout(later, wait);
    };
}

// explicitDir ('asc' / 'desc') comes from the column menu; without it a header click toggles.
function sortCatalogList(sortKey, defaultDir, explicitDir) {
    if (!sortKey) return;

    const url = new URL(window.location.href);
    const currentSort = url.searchParams.get('sortby') || '';
    const currentDir = url.searchParams.get('sortdir') || '';
    const firstDir = defaultDir || (sortKey === 'name' || sortKey === 'genre' ? 'asc' : 'desc');
    const nextDir = explicitDir === 'asc' || explicitDir === 'desc'
        ? explicitDir
        : (currentSort === sortKey ? (currentDir === 'asc' ? 'desc' : 'asc') : firstDir);

    url.searchParams.set('sortby', sortKey);
    url.searchParams.set('sortdir', nextDir);
    url.searchParams.set('page', '0');
    url.searchParams.set('view', 'table');
    window.location.href = url.toString();
}

function navigateCatalogListRow(row) {
    const directUrl = row.dataset.directUrl;
    if (directUrl) {
        window.location.href = directUrl;
        return;
    }

    const filterType = row.dataset.filterType;
    const filterValue = row.dataset.filterValue;
    if (!filterType || !filterValue) return;

    window.location.href = '/songs?'
        + filterType + '=' + encodeURIComponent(filterValue)
        + '&' + filterType + 'Mode=includes';
}

// Columns that can never be hidden from the catalog table.
const CATALOG_TABLE_PINNED_COLS = ['rank', 'name'];
let catalogColumnMenu = null;

function catalogTableHiddenKey() {
    return 'catalogTableHidden:' + window.location.pathname;
}

function readCatalogHiddenColumns() {
    try {
        const parsed = JSON.parse(localStorage.getItem(catalogTableHiddenKey()) || '[]');
        return Array.isArray(parsed) ? parsed.filter(function(col) {
            return typeof col === 'string' && CATALOG_TABLE_PINNED_COLS.indexOf(col) === -1;
        }) : [];
    } catch (e) {
        return [];
    }
}

function writeCatalogHiddenColumns(cols) {
    try {
        if (cols.length) {
            localStorage.setItem(catalogTableHiddenKey(), JSON.stringify(cols));
        } else {
            localStorage.removeItem(catalogTableHiddenKey());
        }
    } catch (e) {
        // Storage unavailable: hiding still works for this page view.
    }
}

function getCatalogHeaderCells(table) {
    return Array.from(table.querySelectorAll('thead tr.cl-head-row th[data-col]'));
}

function setCatalogColumnHidden(table, col, hidden) {
    if (!col || CATALOG_TABLE_PINNED_COLS.indexOf(col) !== -1) return;
    const cols = readCatalogHiddenColumns().filter(function(c) { return c !== col; });
    if (hidden) cols.push(col);
    writeCatalogHiddenColumns(cols);
    applyCatalogHiddenColumns(table);
}

function applyCatalogHiddenColumns(table) {
    const headerCols = getCatalogHeaderCells(table).map(function(th) { return th.dataset.col; });
    const userHidden = readCatalogHiddenColumns().filter(function(col) { return headerCols.indexOf(col) !== -1; });
    // Hidden by hand (Columns menu) plus hidden by the Show buttons; only the first count as "hidden" in the menu
    const measureHidden = table.querySelector('.cl-split') ? catalogMeasureHiddenColumns() : [];
    const hidden = userHidden.concat(measureHidden.filter(function(col) {
        return headerCols.indexOf(col) !== -1 && userHidden.indexOf(col) === -1;
    }));

    table.querySelectorAll('[data-col]').forEach(function(cell) {
        cell.classList.toggle('cl-col-hidden', hidden.indexOf(cell.dataset.col) !== -1);
    });

    const emptyCell = table.querySelector('tbody tr.no-data td');
    if (emptyCell) emptyCell.colSpan = Math.max(headerCols.length - hidden.length, 1);

    const count = document.getElementById('catalogColumnsCount');
    if (count) {
        count.hidden = userHidden.length === 0;
        count.textContent = userHidden.length + ' hidden';
    }

    const pop = document.getElementById('catalogColumnsPop');
    if (pop && !pop.hidden) renderCatalogColumnsPopover(table);
}

function renderCatalogColumnsPopover(table) {
    const pop = document.getElementById('catalogColumnsPop');
    if (!pop) return;
    const hidden = readCatalogHiddenColumns();
    const hiddenHeaders = getCatalogHeaderCells(table).filter(function(th) {
        return hidden.indexOf(th.dataset.col) !== -1;
    });

    pop.innerHTML = '';
    const title = document.createElement('div');
    title.className = 'cl-columns-pop-title';
    title.textContent = 'Hidden columns';
    pop.appendChild(title);

    if (!hiddenHeaders.length) {
        const empty = document.createElement('div');
        empty.className = 'cl-columns-pop-empty';
        empty.textContent = 'No hidden columns. Use the arrow on a header to hide one.';
        pop.appendChild(empty);
        return;
    }

    hiddenHeaders.forEach(function(th) {
        const row = document.createElement('div');
        row.className = 'cl-columns-pop-row';
        const label = document.createElement('span');
        label.textContent = th.dataset.colLabel || th.textContent.trim();
        const show = document.createElement('button');
        show.type = 'button';
        show.className = 'cl-columns-show';
        show.textContent = 'Show';
        show.addEventListener('click', function(event) {
            event.stopPropagation();
            setCatalogColumnHidden(table, th.dataset.col, false);
        });
        row.appendChild(label);
        row.appendChild(show);
        pop.appendChild(row);
    });

    const showAll = document.createElement('button');
    showAll.type = 'button';
    showAll.className = 'cl-columns-show-all';
    showAll.textContent = 'Show all';
    showAll.addEventListener('click', function(event) {
        event.stopPropagation();
        writeCatalogHiddenColumns([]);
        applyCatalogHiddenColumns(table);
    });
    pop.appendChild(showAll);
}

function setCatalogColumnsPopoverOpen(table, open) {
    const pop = document.getElementById('catalogColumnsPop');
    const button = document.getElementById('catalogColumnsBtn');
    if (!pop || !button) return;
    if (open) {
        closeCatalogColumnMenu();
        renderCatalogColumnsPopover(table);
    }
    pop.hidden = !open;
    button.setAttribute('aria-expanded', open ? 'true' : 'false');
}

function closeCatalogColumnMenu() {
    if (!catalogColumnMenu) return;
    catalogColumnMenu.menu.remove();
    catalogColumnMenu.button.setAttribute('aria-expanded', 'false');
    catalogColumnMenu = null;
}

function openCatalogColumnMenu(table, header, button) {
    const sameHeader = catalogColumnMenu && catalogColumnMenu.header === header;
    closeCatalogColumnMenu();
    if (sameHeader) return;
    setCatalogColumnsPopoverOpen(table, false);

    const sortKey = header.getAttribute('data-sort-key');
    const col = header.dataset.col;
    const currentDir = header.classList.contains('sort-asc') ? 'asc' : (header.classList.contains('sort-desc') ? 'desc' : '');
    const menu = document.createElement('div');
    menu.className = 'cl-col-menu';
    menu.setAttribute('role', 'menu');

    const title = document.createElement('div');
    title.className = 'cl-col-menu-title';
    title.textContent = header.dataset.colLabel || '';
    menu.appendChild(title);

    function addItem(label, onClick, active) {
        const item = document.createElement('button');
        item.type = 'button';
        item.className = 'cl-col-menu-item' + (active ? ' is-active' : '');
        item.setAttribute('role', 'menuitem');
        item.textContent = label;
        item.addEventListener('click', function(event) {
            event.stopPropagation();
            closeCatalogColumnMenu();
            onClick();
        });
        menu.appendChild(item);
    }

    if (sortKey) {
        addItem('Sort high to low', function() {
            sortCatalogList(sortKey, header.getAttribute('data-default-dir'), 'desc');
        }, currentDir === 'desc');
        addItem('Sort low to high', function() {
            sortCatalogList(sortKey, header.getAttribute('data-default-dir'), 'asc');
        }, currentDir === 'asc');
        const sep = document.createElement('div');
        sep.className = 'cl-col-menu-sep';
        menu.appendChild(sep);
    }

    if (CATALOG_TABLE_PINNED_COLS.indexOf(col) === -1) {
        addItem('Hide column', function() {
            setCatalogColumnHidden(table, col, true);
        }, false);
    } else if (menu.lastElementChild && menu.lastElementChild.className === 'cl-col-menu-sep') {
        menu.lastElementChild.remove();
    }

    document.body.appendChild(menu);
    const rect = header.getBoundingClientRect();
    const minLeft = window.scrollX + 8;
    const maxLeft = window.scrollX + document.documentElement.clientWidth - menu.offsetWidth - 8;
    menu.style.top = (rect.bottom + window.scrollY + 4) + 'px';
    menu.style.left = Math.max(minLeft, Math.min(rect.left + window.scrollX, maxLeft)) + 'px';

    button.setAttribute('aria-expanded', 'true');
    catalogColumnMenu = { menu: menu, header: header, button: button };
}

// Mirrors TimeFormatUtils.formatTime: "2d 5h", "3h 45m" or "20m".
function formatCatalogTableTime(totalSeconds) {
    const seconds = Math.max(0, Math.floor(totalSeconds || 0));
    if (seconds === 0) return '0m';
    const days = Math.floor(seconds / 86400);
    const hours = Math.floor((seconds % 86400) / 3600);
    const minutes = Math.floor((seconds % 3600) / 60);
    if (days > 0) return days + 'd ' + hours + 'h';
    if (hours > 0) return hours + 'h ' + minutes + 'm';
    return minutes + 'm';
}

function computeCatalogTableTotals(table) {
    table.querySelectorAll('tfoot td[data-total]').forEach(function(footCell) {
        const cells = Array.from(table.querySelectorAll('tbody td[data-col="' + footCell.dataset.col + '"]'));
        const mode = footCell.dataset.total;

        if (mode === 'time') {
            footCell.textContent = formatCatalogTableTime(cells.reduce(function(sum, cell) {
                return sum + (parseFloat(cell.dataset.seconds) || 0);
            }, 0));
        } else if (mode === 'pct') {
            let male = 0;
            let total = 0;
            cells.forEach(function(cell) {
                male += parseFloat(cell.dataset.m) || 0;
                total += parseFloat(cell.dataset.t) || 0;
            });
            if (total > 0) {
                const pct = male * 100 / total;
                footCell.textContent = pct.toFixed(1) + '%';
                footCell.classList.add(pct >= 50 ? 'male-lean' : 'female-lean');
            } else {
                footCell.textContent = '-';
            }
        } else {
            footCell.textContent = String(cells.reduce(function(sum, cell) {
                return sum + (parseInt(cell.textContent.replace(/[^\d-]/g, ''), 10) || 0);
            }, 0));
        }
    });
}

function readCatalogTableCellValue(cell) {
    if (cell.dataset.col === 'time') return parseFloat(cell.dataset.seconds) || 0;
    return parseInt(cell.textContent.replace(/[^\d-]/g, ''), 10) || 0;
}

function formatCatalogShare(value, total) {
    if (!(total > 0)) return '-';
    const pct = value * 100 / total;
    if (pct > 0 && pct < 0.05) return '<0.1%';
    return pct.toFixed(1) + '%';
}

// "Share of total" columns: each row's artists / albums / songs / plays / time as a % of the column total.
function computeCatalogTableShares(table) {
    const totals = {};
    table.querySelectorAll('td[data-share-of]').forEach(function(shareCell) {
        const source = shareCell.dataset.shareOf;
        if (!(source in totals)) {
            totals[source] = Array.from(table.querySelectorAll('tbody td[data-col="' + source + '"]'))
                .reduce(function(sum, cell) { return sum + readCatalogTableCellValue(cell); }, 0);
        }
        const total = totals[source];
        if (shareCell.closest('tfoot')) {
            shareCell.textContent = total > 0 ? '100.0%' : '-';
            return;
        }
        const sourceCell = shareCell.parentElement.querySelector('td[data-col="' + source + '"]');
        shareCell.textContent = formatCatalogShare(sourceCell ? readCatalogTableCellValue(sourceCell) : 0, total);
    });
}

// Show buttons: All keeps every column of numbers; a measure (artists / albums / songs / plays / time) keeps only that measure's
// columns (count, share, male count, male %) and shows the gender split bar under each name for it, as the gender share
// of the row or, in volume mode, scaled against the largest row. Pages start on Plays; another choice is remembered per page.
const CATALOG_SPLIT_MEASURES = { artists: 'Artists', albums: 'Albums', songs: 'Songs', plays: 'Plays', time: 'Time' };
const CATALOG_MEASURE_COLS = {
    artists: ['artists', 'shareartists', 'mcartists', 'maleartist'],
    albums: ['albums', 'sharealbums', 'mcalbums', 'malealbum'],
    songs: ['songs', 'sharesongs', 'mcsongs', 'malesong'],
    plays: ['plays', 'shareplays', 'primary', 'legacy', 'mcplays', 'maleplay'],
    time: ['time', 'sharetime', 'mctime', 'maletime']
};
// Bar columns and the measures they have a bar for; every other choice, All included, leaves them out
const CATALOG_BAR_COLS = { newknown: ['plays', 'time'] };
const CATALOG_SPLIT_GENDERS = ['male', 'female', 'other'];
let catalogSplitState = null;

function catalogTableMeasureKey() {
    return 'catalogTableMeasure:' + window.location.pathname;
}

function readCatalogSplitState() {
    if (!catalogSplitState) {
        let measure = 'plays';
        try {
            const saved = localStorage.getItem(catalogTableMeasureKey());
            if (saved === 'all' || CATALOG_SPLIT_MEASURES[saved]) measure = saved;
        } catch (e) {
            // Storage unavailable: start on Plays.
        }
        catalogSplitState = { measure: measure, scale: 'share' };
    }
    return catalogSplitState;
}

function writeCatalogMeasure(measure) {
    readCatalogSplitState().measure = measure;
    try {
        if (measure === 'plays') {
            localStorage.removeItem(catalogTableMeasureKey());
        } else {
            localStorage.setItem(catalogTableMeasureKey(), measure);
        }
    } catch (e) {
        // Storage unavailable: the choice still holds for this page view.
    }
}

/** Columns the Show buttons hide: every other measure's columns (none on All) and the bars without this measure. */
function catalogMeasureHiddenColumns() {
    const measure = readCatalogSplitState().measure;
    const bars = Object.keys(CATALOG_BAR_COLS).filter(function(col) { return CATALOG_BAR_COLS[col].indexOf(measure) === -1; });
    if (!CATALOG_SPLIT_MEASURES[measure]) return bars;
    return Object.keys(CATALOG_MEASURE_COLS).filter(function(key) { return key !== measure; })
        .reduce(function(cols, key) { return cols.concat(CATALOG_MEASURE_COLS[key]); }, bars);
}

function parseCatalogSplitValues(raw) {
    const parts = String(raw || '').split(',').map(function(part) { return Math.max(0, parseFloat(part) || 0); });
    return { male: parts[0] || 0, female: parts[1] || 0, other: parts[2] || 0, total: (parts[0] || 0) + (parts[1] || 0) + (parts[2] || 0) };
}

/** Segment widths in % of the cell: share of the row's own total, or of the largest row total in volume mode. */
function catalogSplitWidths(values, scale, maxTotal) {
    const base = scale === 'volume' ? maxTotal : values.total;
    const widths = {};
    CATALOG_SPLIT_GENDERS.forEach(function(gender) {
        widths[gender] = base > 0 ? values[gender] * 100 / base : 0;
    });
    return widths;
}

function describeCatalogSplit(values, measure) {
    const format = measure === 'time' ? formatCatalogTableTime : function(value) { return Math.round(value).toLocaleString(); };
    const labels = { male: 'Male', female: 'Female', other: 'Other / unknown' };
    return CATALOG_SPLIT_MEASURES[measure] + ': ' + CATALOG_SPLIT_GENDERS.map(function(gender) {
        const pct = values.total > 0 ? (values[gender] * 100 / values.total).toFixed(1) + '%' : '-';
        return labels[gender] + ' ' + format(values[gender]) + ' (' + pct + ')';
    }).join(', ');
}

function paintCatalogSplitCell(cell, values, widths, measure) {
    CATALOG_SPLIT_GENDERS.forEach(function(gender) {
        const segment = cell.querySelector('.cl-split-' + gender);
        if (segment) segment.style.width = widths[gender] + '%';
    });
    cell.title = describeCatalogSplit(values, measure);
}

function renderCatalogSplitBars(table) {
    const state = readCatalogSplitState();
    document.querySelectorAll('[data-split-measure]').forEach(function(button) {
        button.setAttribute('aria-pressed', String(button.dataset.splitMeasure === state.measure));
    });
    document.querySelectorAll('[data-split-scale]').forEach(function(button) {
        button.setAttribute('aria-pressed', String(button.dataset.splitScale === state.scale));
    });
    document.querySelectorAll('[data-split-scales]').forEach(function(group) {
        group.hidden = !CATALOG_SPLIT_MEASURES[state.measure];
    });
    table.dataset.measure = state.measure;
    // All shows the numbers and no bars
    table.classList.toggle('cl-show-all', !CATALOG_SPLIT_MEASURES[state.measure]);
    const rowCells = Array.from(table.querySelectorAll('tbody .cl-split'));
    if (!rowCells.length || !CATALOG_SPLIT_MEASURES[state.measure]) return;
    const attribute = 'split' + state.measure.charAt(0).toUpperCase() + state.measure.slice(1);
    const rows = rowCells.map(function(cell) { return { cell: cell, values: parseCatalogSplitValues(cell.dataset[attribute]) }; });
    const maxTotal = rows.reduce(function(max, row) { return Math.max(max, row.values.total); }, 0);
    const sum = { male: 0, female: 0, other: 0, total: 0 };

    rows.forEach(function(row) {
        paintCatalogSplitCell(row.cell, row.values, catalogSplitWidths(row.values, state.scale, maxTotal), state.measure);
        Object.keys(sum).forEach(function(key) { sum[key] += row.values[key]; });
    });
    // A footer that carries its own split values (timeframe totals cover every period, not just loaded rows) wins.
    table.querySelectorAll('tfoot .cl-split').forEach(function(cell) {
        const values = cell.dataset[attribute] ? parseCatalogSplitValues(cell.dataset[attribute]) : sum;
        paintCatalogSplitCell(cell, values, catalogSplitWidths(values, 'share', values.total), state.measure);
    });
}

function initializeCatalogSplitBars(table) {
    if (!table.querySelector('.cl-split')) return;
    document.querySelectorAll('[data-split-measure], [data-split-scale]').forEach(function(button) {
        button.addEventListener('click', function() {
            const state = readCatalogSplitState();
            const measure = button.dataset.splitMeasure;
            if (measure) writeCatalogMeasure(CATALOG_SPLIT_MEASURES[measure] ? measure : 'all');
            if (button.dataset.splitScale) state.scale = button.dataset.splitScale === 'volume' ? 'volume' : 'share';
            renderCatalogSplitBars(table);
            applyCatalogHiddenColumns(table);
        });
    });
    renderCatalogSplitBars(table);
}

function markCatalogSortedColumn(table) {
    const sorted = table.querySelector('thead tr.cl-head-row th.sort-asc, thead tr.cl-head-row th.sort-desc');
    if (!sorted || !sorted.dataset.col) return;
    table.querySelectorAll('tbody td[data-col="' + sorted.dataset.col + '"]').forEach(function(cell) {
        cell.classList.add('is-sorted');
    });
}

function initializeCatalogListTable(table) {
    table.querySelectorAll('th[data-sort-key]').forEach(function(header) {
        header.addEventListener('click', function() {
            sortCatalogList(this.getAttribute('data-sort-key'), this.getAttribute('data-default-dir'));
        });
    });

    table.querySelectorAll('.cl-menu-btn').forEach(function(button) {
        button.setAttribute('aria-haspopup', 'true');
        button.setAttribute('aria-expanded', 'false');
        button.addEventListener('click', function(event) {
            event.stopPropagation();
            openCatalogColumnMenu(table, button.closest('th'), button);
        });
    });

    table.addEventListener('click', function(event) {
        if (event.target.closest('a, button, input, select, textarea')) {
            return;
        }
        const row = event.target.closest('.catalog-list-row');
        if (row) navigateCatalogListRow(row);
    });

    const columnsButton = document.getElementById('catalogColumnsBtn');
    const columnsPop = document.getElementById('catalogColumnsPop');
    if (columnsButton && columnsPop) {
        columnsButton.addEventListener('click', function(event) {
            event.stopPropagation();
            setCatalogColumnsPopoverOpen(table, columnsPop.hidden);
        });
        columnsPop.addEventListener('click', function(event) {
            event.stopPropagation();
        });
    }

    document.addEventListener('click', function(event) {
        if (catalogColumnMenu && !catalogColumnMenu.menu.contains(event.target)) closeCatalogColumnMenu();
        if (columnsPop && !columnsPop.hidden && !columnsPop.contains(event.target)) setCatalogColumnsPopoverOpen(table, false);
    });
    document.addEventListener('keydown', function(event) {
        if (event.key !== 'Escape') return;
        closeCatalogColumnMenu();
        setCatalogColumnsPopoverOpen(table, false);
    });
    const container = table.closest('.catalog-list-table-container');
    if (container) container.addEventListener('scroll', closeCatalogColumnMenu, { passive: true });
    window.addEventListener('resize', closeCatalogColumnMenu);

    markCatalogSortedColumn(table);
    computeCatalogTableTotals(table);
    computeCatalogTableShares(table);
    initializeCatalogSplitBars(table);
    applyCatalogHiddenColumns(table);
}

// Re-applies the computed cells after rows are appended (infinite scroll).
function refreshCatalogListTable(table) {
    markCatalogSortedColumn(table);
    computeCatalogTableTotals(table);
    computeCatalogTableShares(table);
    renderCatalogSplitBars(table);
    applyCatalogHiddenColumns(table);
}

// Catalogs lists (genres, countries, years, ...) show only the table; their #tableView carries data-catalog-list.
function initializeCatalogListView() {
    if (!document.querySelector('#tableView[data-catalog-list]')) {
        return;
    }

    const table = document.getElementById('catalogListTable');
    if (table) initializeCatalogListTable(table);
}

document.addEventListener('DOMContentLoaded', function() {
    initializeAdditionalSortSelects();
    initializeMobileToolbarActions();
    initializeMobileSortPanels();
    initializeCatalogListView();
    preserveRandomSeedOnLinks();
    preserveListStateOnFilterSubmit(document.getElementById('filterForm'));

    window.addEventListener('resize', debounce(function() {
        initializeMobileToolbarActions();
        initializeMobileSortPanels();
    }, 80));
});

const lazyCardPageCache = new Map();
let catalogLoadingDepth = 0;

window.showCatalogLoading = function(message) {
    const overlay = document.getElementById('infLoadOverlay');
    if (!overlay) return;
    catalogLoadingDepth++;
    const title = overlay.querySelector('.inf-load-title');
    if (title) title.textContent = message || 'Loading...';
    overlay.classList.add('active');
    overlay.setAttribute('aria-hidden', 'false');
};

window.hideCatalogLoading = function() {
    const overlay = document.getElementById('infLoadOverlay');
    if (!overlay) return;
    catalogLoadingDepth = Math.max(0, catalogLoadingDepth - 1);
    if (catalogLoadingDepth === 0) {
        overlay.classList.remove('active');
        overlay.setAttribute('aria-hidden', 'true');
    }
};

function getLazyCardIdentity(card) {
    if (card.classList.contains('artist-card')) return { selector: '.artist-card', attribute: 'data-artist-id' };
    if (card.classList.contains('album-card')) return { selector: '.album-card', attribute: 'data-album-id' };
    return { selector: '.song-card', attribute: 'data-song-id' };
}

function fetchLazyCardPage(card) {
    const resultIndex = card.dataset.resultIndex || '0';
    const url = new URL(window.location.href);
    url.searchParams.set('page', resultIndex);
    url.searchParams.set('perpage', '1');
    url.searchParams.set('includeExtendedStats', 'true');
    url.searchParams.set('lazyCard', 'true');
    const cacheKey = url.pathname + '?' + url.searchParams.toString();

    if (!lazyCardPageCache.has(cacheKey)) {
        const request = fetch(url.toString())
            .then(function(response) {
                if (!response.ok) throw new Error('Unable to load card details');
                return response.text();
            })
            .then(function(html) {
                return new DOMParser().parseFromString(html, 'text/html');
            })
            .catch(function(error) {
                lazyCardPageCache.delete(cacheKey);
                throw error;
            });
        lazyCardPageCache.set(cacheKey, request);
    }
    return lazyCardPageCache.get(cacheKey);
}

function populateAlbumFullListenMetrics(target, data) {
    const first = target.querySelector('.first-full-listen-value');
    const last = target.querySelector('.last-full-listen-value');
    const plays = target.querySelector('.full-album-plays-value');
    if (!data.fullListenEligible) {
        if (first) first.textContent = 'Not an album';
        if (last) last.textContent = 'Not an album';
        if (plays) plays.textContent = 'Not an album';
        return;
    }
    if (first) first.textContent = data.firstFullListenDate || 'N/A';
    if (last) last.textContent = data.lastFullListenDate || 'N/A';
    if (plays) plays.textContent = data.fullAlbumPlays ?? 0;
}

function loadAlbumFullListenMetrics(card) {
    const albumId = card.getAttribute('data-album-id');
    if (!albumId) return Promise.resolve();
    if (card.dataset.fullListenEligible === 'false') {
        populateAlbumFullListenMetrics(card, { fullListenEligible: false });
        return Promise.resolve();
    }
    if (!card._fullListenMetricsPromise) {
        card._fullListenMetricsPromise = fetch('/albums/api/' + albumId + '/last-full-listen')
            .then(function(response) {
                if (!response.ok) throw new Error('Unable to load album full-listen metrics');
                return response.json();
            })
            .catch(function(error) {
                card._fullListenMetricsPromise = null;
                throw error;
            });
    }
    return card._fullListenMetricsPromise.then(function(data) {
        populateAlbumFullListenMetrics(card, data);
    });
}

async function hydrateLazyCardDetails(card) {
    if (card.dataset.extendedStatsLoaded === 'true') return;

    const identity = getLazyCardIdentity(card);
    const id = card.getAttribute(identity.attribute);
    const documentWithDetails = await fetchLazyCardPage(card);
    const sourceCard = Array.from(documentWithDetails.querySelectorAll(identity.selector))
        .find(function(candidate) { return candidate.getAttribute(identity.attribute) === id; });
    const sourceDetails = sourceCard ? sourceCard.querySelector('.card-modal-text-stats') : null;
    const currentDetails = card.querySelector('.card-modal-text-stats');
    if (!sourceDetails || !currentDetails) throw new Error('Card details were not present in the lazy response');

    currentDetails.replaceWith(sourceDetails.cloneNode(true));
    if (card.classList.contains('album-card')) {
        await loadAlbumFullListenMetrics(card);
    }
    card.dataset.extendedStatsLoaded = 'true';
}

async function openCardWithLazyDetails(card) {
    if (!card) return;
    if (window.innerWidth <= 768 && card.classList.contains('mobile-expanded')) {
        card.classList.remove('mobile-expanded');
        return;
    }

    window.showCatalogLoading('Loading details...');
    try {
        await hydrateLazyCardDetails(card);

        if (window.innerWidth <= 768) {
            card.classList.add('mobile-expanded');
            if (window.loadConsistencyRanks) window.loadConsistencyRanks(card);
            return;
        }

        const modal = document.getElementById('cardDetailModal');
        if (!modal) return;
        const clone = card.cloneNode(true);
        clone.querySelectorAll('[id]').forEach(function(el) { el.removeAttribute('id'); });
        const body = modal.querySelector('.card-detail-modal-body');
        body.innerHTML = '';
        body.appendChild(clone);
        if (window.loadConsistencyRanks) window.loadConsistencyRanks(body);
        modal.classList.add('show');
        document.body.style.overflow = 'hidden';
    } catch (error) {
        console.error('Error loading card details:', error);
    } finally {
        window.hideCatalogLoading();
    }
}

/** Open a card after its expanded statistics have been loaded and cached. */
function openCardModal(btn) {
    return openCardWithLazyDetails(btn.closest('.artist-card, .album-card, .song-card'));
}

// Add click listener for mobile cards to expand inline
document.addEventListener('click', function(e) {
    if (window.innerWidth <= 768) {
        const card = e.target.closest('.artist-card, .album-card, .song-card');
        // Only expand if clicking the card itself, not a link or the expand toggle
        if (card && !e.target.closest('a') && !e.target.closest('.card-expand-toggle') && !e.target.closest('.clickable-image')) {
            openCardWithLazyDetails(card);
        }
    }
});

/**
 * Close the card detail modal.
 */
function closeCardModal() {
    var modal = document.getElementById('cardDetailModal');
    if (modal) {
        modal.classList.remove('show');
        document.body.style.overflow = '';
    }
}

// Close card modal on Escape key
document.addEventListener('keydown', function(e) {
    if (e.key === 'Escape') {
        closeCardModal();
    }
});

function cancelPendingSearchNavigation() {
    if (!window.__listSearchNavigationPending) {
        return;
    }

    if (typeof window.stop === 'function') {
        window.stop();
    }

    window.__listSearchNavigationPending = false;
}

/**
 * Perform search while preserving current URL filters.
 * @param {string} searchQuery - The search query string
 */
function performSearchWithFilters(searchQuery) {
    cancelPendingSearchNavigation();

    // Get current URL parameters
    const currentUrl = new URL(window.location);
    
    // Update or set the search query
    if (searchQuery && searchQuery.trim() !== '') {
        currentUrl.searchParams.set('q', searchQuery.trim());
    } else {
        currentUrl.searchParams.delete('q');
    }
    
    // Reset to page 0 when searching
    currentUrl.searchParams.set('page', '0');
    
    // Navigate with all preserved parameters
    window.__listSearchNavigationPending = true;
    window.location.href = currentUrl.toString();
}

function isFilterControlActive(control) {
    if (!control || control.disabled || !control.name) return false;

    const name = control.name;
    if (['q', 'sortby', 'sortdir', 'sortby2', 'sortdir2', 'sortby3', 'sortdir3', 'page', 'perpage', 'view', 'tab'].includes(name)) {
        return false;
    }

    if (control.type === 'hidden') {
        const value = (control.value || '').trim();
        return (name.endsWith('Mode') && ['isnull', 'isnotnull'].includes(value.toLowerCase()))
            || (!name.endsWith('Mode') && value !== '');
    }

    if (control.type === 'checkbox' || control.type === 'radio') {
        return control.checked;
    }

    if (control.tagName === 'SELECT') {
        return Array.from(control.selectedOptions || []).some(option => (option.value || '').trim() !== '');
    }

    return (control.value || '').trim() !== '';
}

/* ---------- Shared filter panel (Artists, Albums, Songs, Timeframes lists) ---------- */

/** Radios are mode pickers (e.g. Image Theme has / doesn't have), not values. */
function filterItemHasValue(filterItem) {
    const hasActiveControl = Array.from(filterItem.querySelectorAll('input, select, textarea'))
        .some(control => control.type !== 'radio' && isFilterControlActive(control));
    return hasActiveControl || !!filterItem.querySelector('.multi-select-chip, .chip-select-chip');
}

function setFilterItemExpanded(header, expanded) {
    if (!header) return;
    const content = header.nextElementSibling;
    header.classList.toggle('active', expanded);
    header.setAttribute('aria-expanded', String(expanded));
    if (content) content.classList.toggle('expanded', expanded);
}

function expandFilterItem(filterItem) {
    if (filterItem) setFilterItemExpanded(filterItem.querySelector('.filter-item-header'), true);
}

/** Opening a filter goes straight to its values: the options open, or the first search / number box gets the cursor. */
function openFilterItemValues(filterItem) {
    const display = filterItem.querySelector('.multi-select-display');
    if (display) {
        // Off while the filter is on Is null / Is not null
        if (!display.classList.contains('disabled')) {
            // Without room for the 300px list and the footer below, bring the filter to the top of the panel
            // (after opening: near the panel's end, the open list is what leaves room to scroll)
            const isTight = window.innerHeight - display.getBoundingClientRect().bottom < 380;
            display.click();
            if (isTight) filterItem.scrollIntoView();
        }
        return;
    }
    const input = Array.from(filterItem.querySelectorAll('.chip-select-input, input[type="number"]'))
        .find(control => control.getClientRects().length > 0);
    if (input) input.focus();
}

window.toggleFilterItem = function(header) {
    const expanded = !header.classList.contains('active');
    const filterItem = header.closest('.filter-item');
    setFilterItemExpanded(header, expanded);
    filterItem.querySelectorAll('.multi-select-dropdown.show').forEach(dropdown => dropdown.classList.remove('show'));
    // After this click finishes: a click outside an options list closes it
    if (expanded) window.setTimeout(() => openFilterItemValues(filterItem), 0);
};

/** Marks items that hold a value (lime dot) and updates the "N active" pill in the panel header. */
function refreshFilterPanelState() {
    const panel = document.getElementById('filterPanel');
    if (!panel) return 0;

    let count = 0;
    panel.querySelectorAll('.filter-item').forEach(filterItem => {
        const hasValue = filterItemHasValue(filterItem);
        filterItem.classList.toggle('has-value', hasValue);
        if (hasValue) count++;
    });

    const header = panel.querySelector('.filter-header');
    if (header) {
        let pill = header.querySelector('.filter-header-count');
        if (!pill) {
            pill = document.createElement('span');
            pill.className = 'filter-header-count';
            const title = header.querySelector('h3');
            if (title) title.after(pill); else header.prepend(pill);
        }
        pill.textContent = count > 0 ? count + ' active' : '';
    }
    return count;
}

function expandActiveFilterItems() {
    const panel = document.getElementById('filterPanel');
    if (!panel) return;
    panel.querySelectorAll('.filter-item').forEach(filterItem => {
        if (filterItemHasValue(filterItem)) expandFilterItem(filterItem);
    });
}

function isFilterPanelOpen() {
    const panel = document.getElementById('filterPanel');
    return !!panel && panel.style.display === 'block';
}

window.toggleFilters = function() {
    const panel = document.getElementById('filterPanel');
    if (!panel) return;
    const isMobile = window.innerWidth <= 768;

    if (isFilterPanelOpen()) {
        panel.style.display = 'none';
        document.body.style.overflow = '';
        document.querySelectorAll('.filter-sheet-overlay').forEach(overlay => overlay.remove());
        return;
    }

    panel.style.display = 'block';
    if (isMobile) document.body.style.overflow = 'hidden';
    const overlay = document.createElement('div');
    overlay.className = 'filter-sheet-overlay';
    overlay.addEventListener('click', () => window.toggleFilters());
    document.body.appendChild(overlay);
    requestAnimationFrame(() => { overlay.style.opacity = '1'; });

    refreshFilterPanelState();
    expandActiveFilterItems();
};

document.addEventListener('keydown', event => {
    if (event.key === 'Escape' && isFilterPanelOpen()
            && !document.querySelector('#filterPanel .multi-select-dropdown.show')) {
        window.toggleFilters();
    }
});

document.addEventListener('DOMContentLoaded', () => {
    const panel = document.getElementById('filterPanel');
    if (!panel) return;

    // Applied filters at page load: badge on every Filters button of the page
    const appliedCount = refreshFilterPanelState();
    if (appliedCount > 0) {
        document.querySelectorAll('.filter-toggle').forEach(button => {
            button.dataset.count = String(appliedCount);
        });
    }

    panel.querySelectorAll('.filter-item-header').forEach(header => {
        header.setAttribute('role', 'button');
        header.setAttribute('tabindex', '0');
        header.setAttribute('aria-expanded', String(header.classList.contains('active')));
        header.addEventListener('keydown', event => {
            if (event.key === 'Enter' || event.key === ' ') {
                event.preventDefault();
                window.toggleFilterItem(header);
            }
        });
    });

    // Live dots while editing; chip changes happen through clicks, so recheck after them too
    const refreshSoon = () => window.setTimeout(refreshFilterPanelState, 0);
    panel.addEventListener('input', refreshSoon);
    panel.addEventListener('change', refreshSoon);
    panel.addEventListener('click', refreshSoon);
});

/**
 * Handle sticky sidebar logic for detail pages.
 * Makes the sidebar stick to the bottom if it's taller than the viewport.
 */
document.addEventListener('DOMContentLoaded', () => {
    initSavedFilters();

    const sidebar = document.querySelector('.detail-sidebar');
    if (!sidebar) return;

    function updateSidebarSticky() {
        const viewportHeight = window.innerHeight;
        const sidebarHeight = sidebar.offsetHeight;
        
        if (sidebarHeight + 40 > viewportHeight) {
            sidebar.style.top = (viewportHeight - sidebarHeight - 20) + 'px';
        } else {
            sidebar.style.top = '20px';
        }
    }

    window.addEventListener('resize', updateSidebarSticky);
    
    // Use ResizeObserver if available
    if (window.ResizeObserver) {
        const observer = new ResizeObserver(updateSidebarSticky);
        observer.observe(sidebar);
    }
    
    // Also update if images load
    const images = sidebar.querySelectorAll('img');
    images.forEach(img => {
        if (!img.complete) {
            img.addEventListener('load', updateSidebarSticky);
        }
    });

    updateSidebarSticky();
});


/* Filter chips, multi-select dropdowns and sort controls shared by the Artists, Albums and Songs list pages
   (the Timeframes list keeps its own variants of some of these, declared later so they win there). */
function applyFilters() {
    document.getElementById('filterForm').requestSubmit();
}

function changeSortBy(level, sortValue) {
    changeListSort(level, sortValue);
}

// Hide already-selected options in all multi-select dropdowns
function hideSelectedDropdownOptions() {
    document.querySelectorAll('.multi-select-dropdown').forEach(dropdown => {
        dropdown.querySelectorAll('input[type="checkbox"]:checked').forEach(checkbox => {
            const optionElement = checkbox.closest('.multi-select-option');
            if (optionElement) optionElement.style.display = 'none';
        });
    });
}

function removeAccountChip(event, value) {
    event.stopPropagation();
    
    // Uncheck the checkbox and show option back
    const dropdown = document.getElementById('accountDropdown');
    const checkbox = dropdown.querySelector(`input[value="${value}"]`);
    if (checkbox) {
        checkbox.checked = false;
        const optionElement = checkbox.closest('.multi-select-option');
        if (optionElement) optionElement.style.display = '';
    }
    
    // Remove the chip
    const chipsContainer = document.getElementById('accountChips');
    const chip = chipsContainer.querySelector(`[data-value="${value}"]`);
    if (chip) chip.remove();
    
    // Show placeholder if no chips left
    const labelElement = chipsContainer.nextElementSibling;
    if (chipsContainer.children.length === 0) {
        if (labelElement && labelElement.classList.contains('multi-select-label')) {
            labelElement.style.display = 'block';
        }
    }
}

function removeChip(event, filterName, value) {
    event.stopPropagation();
    
    // Uncheck the checkbox and show option back
    const dropdown = document.getElementById(filterName + 'Dropdown');
    const checkbox = dropdown.querySelector(`input[value="${value}"]`);
    if (checkbox) {
        checkbox.checked = false;
        const optionElement = checkbox.closest('.multi-select-option');
        if (optionElement) optionElement.style.display = '';
    }
    
    // Remove the chip (find button by data-value, then remove its parent span)
    const chipsContainer = document.getElementById(filterName + 'Chips');
    const chipButton = chipsContainer.querySelector(`button[data-value="${value}"]`);
    if (chipButton && chipButton.parentElement) chipButton.parentElement.remove();
    
    // Show placeholder if no chips left
    const labelElement = chipsContainer.nextElementSibling;
    if (chipsContainer.children.length === 0) {
        if (labelElement && labelElement.classList.contains('multi-select-label')) {
            labelElement.style.display = 'block';
        }
    }
}

function removeCountryChip(event, value) {
    event.stopPropagation();
    
    // Uncheck the checkbox and show option back
    const dropdown = document.getElementById('countryDropdown');
    const checkbox = dropdown.querySelector(`input[value="${value}"]`);
    if (checkbox) {
        checkbox.checked = false;
        const optionElement = checkbox.closest('.multi-select-option');
        if (optionElement) optionElement.style.display = '';
    }
    
    // Remove the chip
    const chipsContainer = document.getElementById('countryChips');
    const chip = chipsContainer.querySelector(`[data-value="${value}"]`);
    if (chip) chip.remove();
    
    // Show placeholder if no chips left
    const labelElement = chipsContainer.nextElementSibling;
    if (chipsContainer.children.length === 0) {
        if (labelElement && labelElement.classList.contains('multi-select-label')) {
            labelElement.style.display = 'block';
        }
    }
}

function removeFilter(...paramNames) {
    const url = new URL(window.location);
    paramNames.forEach(paramName => url.searchParams.delete(paramName));
    window.location.href = url.toString();
}

function toggleSortDirection(level) {
    toggleListSortDirection(level);
}

function updateAccountChips(checkbox) {
    const chipsContainer = document.getElementById('accountChips');
    const labelElement = chipsContainer.nextElementSibling;
    const value = checkbox.value;
    const displayText = value === 'vatito' ? 'Primary (vatito)' : 'Legacy (robertlover)';
    const optionElement = checkbox.closest('.multi-select-option');
    
    if (checkbox.checked) {
        // Add chip
        const chip = document.createElement('span');
        chip.className = 'multi-select-chip';
        chip.setAttribute('data-value', value);
        chip.innerHTML = `
            <span>${displayText}</span>
            <button type="button" class="multi-select-chip-remove" onclick="removeAccountChip(event, '${value}')" data-value="${value}">×</button>
        `;
        chipsContainer.appendChild(chip);
        // Hide selected option from dropdown
        if (optionElement) optionElement.style.display = 'none';
        
        // Hide placeholder
        if (labelElement && labelElement.classList.contains('multi-select-label')) {
            labelElement.style.display = 'none';
        }
    } else {
        // Remove chip
        const chip = chipsContainer.querySelector(`[data-value="${value}"]`);
        if (chip) chip.remove();
        // Show option back in dropdown
        if (optionElement) optionElement.style.display = '';
        
        // Show placeholder if no chips left
        if (chipsContainer.children.length === 0) {
            if (labelElement && labelElement.classList.contains('multi-select-label')) {
                labelElement.style.display = 'block';
            }
        }
    }
}

function updateChips(filterName, checkbox) {
    const chipsContainer = document.getElementById(filterName + 'Chips');
    const labelElement = chipsContainer.nextElementSibling;
    const value = checkbox.value;
    const text = checkbox.parentElement.textContent.trim();
    const optionElement = checkbox.closest('.multi-select-option');
    
    if (checkbox.checked) {
        // Add chip
        const chip = document.createElement('span');
        chip.className = 'multi-select-chip';
        chip.setAttribute('data-value', value);
        chip.innerHTML = `
            <span>${text}</span>
            <button type="button" class="multi-select-chip-remove" onclick="removeChip(event, '${filterName}', ${value})" data-value="${value}">×</button>
        `;
        chipsContainer.appendChild(chip);
        // Hide selected option from dropdown
        if (optionElement) optionElement.style.display = 'none';
    } else {
        // Remove chip
        const chip = chipsContainer.querySelector(`[data-value="${value}"]`);
        if (chip) chip.remove();
        // Show option back in dropdown
        if (optionElement) optionElement.style.display = '';
    }
    
    // Show/hide placeholder label
    if (chipsContainer.children.length > 0) {
        if (labelElement && labelElement.classList.contains('multi-select-label')) {
            labelElement.style.display = 'none';
        }
    } else {
        if (labelElement && labelElement.classList.contains('multi-select-label')) {
            labelElement.style.display = 'block';
        }
    }
}

function updateCountryChips(checkbox) {
    const chipsContainer = document.getElementById('countryChips');
    const labelElement = chipsContainer.nextElementSibling;
    const value = checkbox.value;
    const text = checkbox.parentElement.textContent.trim();
    const optionElement = checkbox.closest('.multi-select-option');
    
    if (checkbox.checked) {
        // Add chip
        const chip = document.createElement('span');
        chip.className = 'multi-select-chip';
        chip.setAttribute('data-value', value);
        chip.innerHTML = `
            <span>${text}</span>
            <button type="button" class="multi-select-chip-remove" onclick="removeCountryChip(event, '${value.replace(/'/g, "\\'")}')" data-value="${value}">×</button>
        `;
        chipsContainer.appendChild(chip);
        // Hide selected option from dropdown
        if (optionElement) optionElement.style.display = 'none';
    } else {
        // Remove chip
        const chip = chipsContainer.querySelector(`[data-value="${value}"]`);
        if (chip) chip.remove();
        // Show option back in dropdown
        if (optionElement) optionElement.style.display = '';
    }
    
    // Show/hide placeholder label
    if (chipsContainer.children.length > 0) {
        if (labelElement && labelElement.classList.contains('multi-select-label')) {
            labelElement.style.display = 'none';
        }
    } else {
        if (labelElement && labelElement.classList.contains('multi-select-label')) {
            labelElement.style.display = 'block';
        }
    }
}

/**
 * Card-view infinite scroll + "Load all" for the Artists, Albums and Songs list pages: fetches the next page,
 * appends its cards before #scrollSentinel and keeps the counter and Load all button in sync with the Table view.
 * afterAppend(grid) runs after each batch (e.g. to bind tooltips on the new cards).
 */
function initCatalogInfiniteScroll(gridId, cardSelector, afterAppend) {
    const grid = document.getElementById(gridId);
    if (!grid) return;

    let currentPage = parseInt(grid.dataset.currentPage, 10);
    const totalPages = parseInt(grid.dataset.totalPages, 10);
    const sentinel = document.getElementById('scrollSentinel');
    const overlay = document.getElementById('infLoadOverlay');
    const overlayTitle = overlay ? overlay.querySelector('.inf-load-title') : null;
    const endMsg = document.getElementById('scrollEnd');
    const loadAllButton = document.getElementById('loadAllResultsButton');

    if (currentPage === 0) {
        document.querySelectorAll('.pagination').forEach(el => el.style.display = 'none');
    }

    if (totalPages <= 1 || currentPage >= totalPages - 1) {
        if (totalPages > 0) endMsg.hidden = false;
        return;
    }

    let loading = false;
    let loadAllInProgress = false;
    let cardLoadAllCompleted = false;
    let tableLoadAllCompleted = false;

    function isTableViewActive() {
        const tableView = document.getElementById('tableView');
        return tableView && tableView.style.display !== 'none';
    }

    const observer = new IntersectionObserver(function(entries) {
        if (entries[0].isIntersecting && !loading) {
            loadNextPage();
        }
    }, { rootMargin: '300px' });

    observer.observe(sentinel);

    function updateCounterText(addedCount) {
        const infoEl = document.querySelector('.pagination-info span');
        if (!infoEl) return;
        const parts = infoEl.textContent.split(' of ');
        if (parts.length === 2) {
            const currentEnd = parseInt(parts[0].split(' - ')[1], 10) || 0;
            infoEl.textContent = parts[0].split(' - ')[0] + ' - ' + (currentEnd + addedCount) + ' of ' + parts[1];
        }
    }

    function getVisibleResultCounts() {
        const infoEl = document.querySelector('.pagination-info span');
        if (!infoEl) {
            return { loadedCount: 0, totalCount: 0 };
        }

        const match = infoEl.textContent.match(/(\d+)\s*-\s*(\d+)\s+of\s+(\d+)/i);
        if (!match) {
            return { loadedCount: 0, totalCount: 0 };
        }

        return {
            loadedCount: parseInt(match[2], 10) || 0,
            totalCount: parseInt(match[3], 10) || 0
        };
    }

    function formatLoadAllText(loadedCount, totalCount) {
        if (typeof window.formatLoadAllProgressText === 'function') {
            return window.formatLoadAllProgressText('Loading all...', loadedCount, totalCount);
        }

        return totalCount > 0
            ? 'Loading all... (' + Math.min(loadedCount, totalCount) + '/' + totalCount + ')'
            : 'Loading all...';
    }

    function updateOverlayTitle() {
        if (!overlayTitle) return;

        if (loadAllInProgress) {
            const progress = getVisibleResultCounts();
            overlayTitle.textContent = formatLoadAllText(progress.loadedCount, progress.totalCount);
            return;
        }

        overlayTitle.textContent = 'Loading more...';
    }

    function updateLoadAllButton() {
        if (!loadAllButton) return;
        if (isTableViewActive()) {
            const progress = typeof window.getTableViewProgressState === 'function'
                ? window.getTableViewProgressState()
                : { loadedCount: 0, totalCount: 0, loading: false, loadAllInProgress: false, allLoaded: false };
            setLoadAllButtonVisibility(tableLoadAllCompleted || progress.allLoaded);
            loadAllButton.disabled = progress.loading || progress.loadAllInProgress;
            loadAllButton.textContent = progress.loadAllInProgress
                ? formatLoadAllText(progress.loadedCount, progress.totalCount)
                : 'Load all';
        } else {
            setLoadAllButtonVisibility(cardLoadAllCompleted || totalPages <= 1 || currentPage >= totalPages - 1);
            loadAllButton.disabled = loading || loadAllInProgress;
            const progress = getVisibleResultCounts();
            loadAllButton.textContent = loadAllInProgress
                ? formatLoadAllText(progress.loadedCount, progress.totalCount)
                : 'Load all';
        }
        loadAllButton.style.opacity = loadAllButton.disabled ? '0.65' : '1';
        loadAllButton.style.cursor = loadAllButton.disabled ? 'wait' : 'pointer';
        updateOverlayTitle();
    }

    function setLoadAllButtonVisibility(hidden) {
        if (!loadAllButton) return;
        loadAllButton.hidden = hidden;
        loadAllButton.style.display = hidden ? 'none' : '';
    }

    function hideLoadAllButtonIfFinished() {
        if (!loadAllButton) return;

        if (isTableViewActive()) {
            const progress = typeof window.getTableViewProgressState === 'function'
                ? window.getTableViewProgressState()
                : null;
            if (progress && progress.allLoaded) {
                tableLoadAllCompleted = true;
                setLoadAllButtonVisibility(true);
            }
            return;
        }

        if (currentPage >= totalPages - 1) {
            cardLoadAllCompleted = true;
            setLoadAllButtonVisibility(true);
        }
    }

    async function loadNextPage() {
        loading = true;
        updateLoadAllButton();
        overlay.classList.add('active');
        currentPage++;
        let addedCount = 0;

        try {
            const url = new URL(window.location.href);
            url.searchParams.set('page', currentPage);
            const resp = await fetch(url.toString());
            if (!resp.ok) throw new Error('Network error');
            const html = await resp.text();
            const doc = new DOMParser().parseFromString(html, 'text/html');
            const newCards = doc.querySelectorAll('#' + gridId + ' ' + cardSelector);
            addedCount = newCards.length;
            newCards.forEach(function(card) { grid.insertBefore(card, sentinel); });
            if (afterAppend) afterAppend(grid);
            updateCounterText(addedCount);
            updateLoadAllButton();
        } catch (e) {
            currentPage--;
        }

        overlay.classList.remove('active');

        if (currentPage >= totalPages - 1) {
            observer.disconnect();
            endMsg.hidden = false;
        }

        loading = false;
        updateLoadAllButton();
        return addedCount > 0;
    }

    window.loadAllInfiniteResults = async function() {
        if (loadAllInProgress || loading || currentPage >= totalPages - 1) {
            return;
        }

        loadAllInProgress = true;
        cardLoadAllCompleted = false;
        observer.disconnect();
        updateLoadAllButton();

        try {
            while (currentPage < totalPages - 1) {
                const advanced = await loadNextPage();
                if (!advanced) {
                    break;
                }
            }
        } finally {
            loadAllInProgress = false;
            updateLoadAllButton();
            hideLoadAllButtonIfFinished();
        }
    };

    window.loadAllVisibleResults = async function() {
        if (isTableViewActive()) {
            if (typeof window.loadAllTableViewResults === 'function') {
                tableLoadAllCompleted = false;
                await window.loadAllTableViewResults();
                hideLoadAllButtonIfFinished();
            }
            return;
        }
        await window.loadAllInfiniteResults();
        hideLoadAllButtonIfFinished();
    };

    window.refreshPageLoadAllButtonState = updateLoadAllButton;

    updateLoadAllButton();
}

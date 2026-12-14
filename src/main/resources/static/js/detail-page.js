/* Shared helpers of the artist, album and song detail pages (profile edit mode, form snapshot/restore,
   tag chips, gallery navigation, fetch result toast). Loaded before the page scripts that call them. */
function cancelEdit() {
    exitEditMode();
}

function captureFormState(formId) {
    const form = document.getElementById(formId);
    if (!form) {
        return null;
    }

    const values = {};
    const selectOptions = {};

    Array.from(form.elements).forEach(element => {
        if (!element.name) {
            return;
        }

        if (element.tagName === 'SELECT' && element.id) {
            selectOptions[element.id] = element.innerHTML;
        }

        if (element.type === 'checkbox' || element.type === 'radio') {
            if (!values[element.name]) {
                values[element.name] = [];
            }
            if (element.checked) {
                values[element.name].push(element.value);
            }
            return;
        }

        if (element.tagName === 'SELECT' && element.multiple) {
            values[element.name] = Array.from(element.selectedOptions).map(option => option.value);
            return;
        }

        values[element.name] = element.value;
    });

    return { values, selectOptions };
}

function cloneStateArray(items) {
    return Array.isArray(items) ? items.map(item => ({ ...item })) : [];
}

function closeProfileMenu() {
    const menu = document.getElementById('profileMenu');
    const button = document.getElementById('profileMenuBtn');
    if (menu && !menu.hidden) {
        menu.hidden = true;
        if (button) {
            button.setAttribute('aria-expanded', 'false');
        }
    }
}

function destroyFlatpickrInstance(inputId) {
    const input = document.getElementById(inputId);
    if (input && input._flatpickr) {
        input._flatpickr.destroy();
    }
}

function destroySearchableSelects(formId) {
    const form = document.getElementById(formId);
    if (!form) {
        return;
    }

    form.querySelectorAll('select[data-searchable-initialized]').forEach(select => {
        const wrapper = select.closest('.searchable-select-wrapper');
        if (wrapper && wrapper.parentNode) {
            wrapper.parentNode.insertBefore(select, wrapper);
            wrapper.remove();
        }
        delete select.dataset.searchableInitialized;
        select.style.display = 'none';
    });
}

function escapeHtml(text) {
    const div = document.createElement('div');
    div.textContent = text;
    return div.innerHTML;
}

function galleryNavigate(direction) {
    let newIndex = currentGalleryIndex + direction;
    // Wrap around carousel
    if (newIndex < 0) newIndex = galleryImages.length - 1;
    if (newIndex >= galleryImages.length) newIndex = 0;
    currentGalleryIndex = newIndex;
    updateGalleryImage();
    updateGalleryUI();
}

// One line of the fetch result toast: what came back for a field and whether it replaced the form value
function fetchResultRow(label, previous, value) {
    const before = previous == null ? '' : String(previous).trim();
    const after = value == null ? '' : String(value).trim();
    return { label, previous: before, value: after, status: before === after ? 'same' : 'changed' };
}

// Puts a fetched value into a text or date input (only when it differs) and returns its toast row
function applyFetchedValue(fieldId, label, value) {
    const input = document.getElementById(fieldId);
    if (!input) {
        return null;
    }
    const row = fetchResultRow(label, input.value, value);
    if (row.status === 'changed') {
        input.value = row.value;
        if (input._flatpickr) {
            input._flatpickr.setDate(row.value, false, 'd/m/Y');
        }
    }
    return row;
}

// yyyy-MM-dd to dd/MM/yyyy; with allowPartial, yyyy-MM and yyyy are padded to the first day
function fetchedDateToDisplay(value, allowPartial) {
    const parts = String(value || '').split('-');
    if (parts.length === 3) {
        return parts[2] + '/' + parts[1] + '/' + parts[0];
    }
    if (!allowPartial) {
        return '';
    }
    if (parts.length === 2) {
        return '01/' + parts[1] + '/' + parts[0];
    }
    if (parts.length === 1 && parts[0].length === 4) {
        return '01/01/' + parts[0];
    }
    return '';
}

// Toast for Local iTunes / External fetches: changed fields first with their old value, then the ones
// that already matched or were skipped. Fetched values reach the form without input events, so the
// orange "unsaved change" outline is refreshed here (it only shows where the value differs from the saved one)
function showFetchResultToast(source, rows, note) {
    if (typeof updateProfileDirtyState === 'function') {
        updateProfileDirtyState();
    }
    const changedCount = rows.filter(row => row.status === 'changed').length;
    const order = { changed: 0, same: 1, skipped: 2 };
    const sorted = rows.slice().sort((a, b) => order[a.status] - order[b.status]);
    const summary = rows.length === 0
        ? 'Nothing found to fill in'
        : changedCount === 0
            ? 'Nothing changed, the form already had these values'
            : changedCount + ' of ' + rows.length + (rows.length === 1 ? ' field' : ' fields') + ' changed';
    const statusText = { changed: 'Changed', same: 'Same', skipped: 'Skipped' };

    let html = '<div class="fetch-toast-summary">' + escapeHtml(summary) + '</div>';
    if (note) {
        html += '<div class="fetch-toast-note">' + escapeHtml(note) + '</div>';
    }
    if (sorted.length > 0) {
        html += '<div class="fetch-toast-rows">' + sorted.map(row => {
            let detail = '';
            if (row.status === 'changed') {
                detail = '<span class="fetch-toast-was">was ' + (row.previous ? escapeHtml(row.previous) : 'empty') + '</span>';
            } else if (row.status === 'skipped' && row.reason) {
                detail = '<span class="fetch-toast-was">' + escapeHtml(row.reason) + '</span>';
            }
            return '<div class="fetch-toast-row is-' + row.status + '">'
                + '<span class="fetch-toast-label">' + escapeHtml(row.label) + '</span>'
                + '<span class="fetch-toast-value">' + escapeHtml(row.value || '-') + detail + '</span>'
                + '<span class="fetch-toast-status">' + statusText[row.status] + '</span>'
                + '</div>';
        }).join('') + '</div>';
    }

    const toast = showToast(html, changedCount > 0 ? 'success' : 'info', changedCount > 0 ? 8000 : 6000,
        'Fetched from ' + source);
    if (toast) {
        toast.classList.add('fetch-toast');
    }
}

// Artist field of the song / album edit form: type to search, pick a result to set the hidden artistId.
// Leaving the field without picking puts the current artist's name back.
function initArtistPicker(onPick) {
    const input = document.getElementById('artistPickerInput');
    const hidden = document.getElementById('artistId');
    const menu = document.getElementById('artistPickerMenu');
    if (!input || !hidden || !menu || input.dataset.ready) {
        return;
    }
    input.dataset.ready = 'true';
    input.dataset.currentName = input.value;
    let timer = null;
    let requestSeq = 0;

    const close = () => {
        menu.hidden = true;
        menu.innerHTML = '';
    };
    const pick = (id, name) => {
        input.value = name;
        input.dataset.currentName = name;
        close();
        if (hidden.value !== String(id)) {
            hidden.value = id;
            hidden.dispatchEvent(new Event('change', { bubbles: true }));
            if (onPick) {
                onPick(id, name);
            }
        }
    };

    input.addEventListener('input', () => {
        clearTimeout(timer);
        const query = input.value.trim();
        if (!query) {
            close();
            return;
        }
        timer = setTimeout(() => {
            const seq = ++requestSeq;
            fetch('/songs/api/artists/search?q=' + encodeURIComponent(query))
                .then(response => response.json())
                .then(artists => {
                    if (seq !== requestSeq || document.activeElement !== input) {
                        return;
                    }
                    menu.innerHTML = artists.length === 0
                        ? '<div class="dt-artist-picker-empty">No artists found</div>'
                        : artists.map(artist => '<button type="button" class="dt-artist-picker-item" data-id="'
                            + artist.artistId + '">' + escapeHtml(artist.artistName) + '</button>').join('');
                    menu.hidden = false;
                })
                .catch(close);
        }, 150);
    });
    // mousedown so the pick lands before the input's blur closes the menu
    menu.addEventListener('mousedown', event => {
        const item = event.target.closest('.dt-artist-picker-item');
        if (item) {
            event.preventDefault();
            pick(item.dataset.id, item.textContent);
        }
    });
    input.addEventListener('blur', () => {
        clearTimeout(timer);
        requestSeq++;
        close();
        input.value = input.dataset.currentName || '';
    });
    input.addEventListener('keydown', event => {
        if (event.key === 'Escape' && !menu.hidden) {
            event.stopPropagation();
            close();
        } else if (event.key === 'Enter') {
            event.preventDefault();
            const first = menu.hidden ? null : menu.querySelector('.dt-artist-picker-item');
            if (first) {
                pick(first.dataset.id, first.textContent);
            }
        }
    });
}

// Discard puts the saved artist back (the hidden artistId is restored with the rest of the form)
function resetArtistPicker() {
    const input = document.getElementById('artistPickerInput');
    if (input) {
        input.value = input.dataset.initialName || '';
        input.dataset.currentName = input.value;
    }
}

function initializeTagChipSelect() {
    tagChipSelect = initChipSelect({
        containerId: 'tagChipSelect',
        inputName: 'tags',
        placeholder: 'Search tags...',
        staticOptions: tagOptions || [],
        valueField: 'id',
        labelField: 'name',
        minChars: 0,
        debounceMs: 100,
        showAllOnFocus: true,
        initialValues: toTagChipValues(initialAssignedTags)
    });
}

function resetTagChipSelect() {
    if (!tagChipSelect) {
        return;
    }
    tagChipSelect.clear();
    toTagChipValues(initialAssignedTags).forEach(tag => tagChipSelect.addChip(tag.value, tag.label));
}

function restoreFormState(formId, state) {
    const form = document.getElementById(formId);
    if (!form || !state) {
        return;
    }

    form.querySelectorAll('select[id]').forEach(select => {
        if (state.selectOptions[select.id] !== undefined) {
            select.innerHTML = state.selectOptions[select.id];
        }
    });

    Array.from(form.elements).forEach(element => {
        if (!element.name) {
            return;
        }

        const savedValue = state.values[element.name];

        if (element.type === 'checkbox' || element.type === 'radio') {
            const selectedValues = Array.isArray(savedValue) ? savedValue : [];
            element.checked = selectedValues.includes(element.value);
            return;
        }

        if (element.tagName === 'SELECT' && element.multiple) {
            const selectedValues = Array.isArray(savedValue) ? savedValue : [];
            Array.from(element.options).forEach(option => {
                option.selected = selectedValues.includes(option.value);
            });
            return;
        }

        element.value = savedValue ?? '';
    });
}

function showDetailSaveOverlay() {
    document.body.classList.add('detail-save-busy');
}

function toTagChipValues(tags) {
    return Array.isArray(tags) ? tags.map(tag => ({ value: tag.id, label: tag.name })) : [];
}

function toggleEdit() {
    if (isEditing) {
        exitEditMode();
    } else {
        enterEditMode();
    }
}

// Overflow menu next to Edit (Fetch image, Fetch external data, Delete)
function toggleProfileMenu(event) {
    event.stopPropagation();
    const menu = document.getElementById('profileMenu');
    const button = document.getElementById('profileMenuBtn');
    if (!menu || !button) {
        return;
    }
    const open = menu.hidden;
    menu.hidden = !open;
    button.setAttribute('aria-expanded', String(open));
}

function updateGalleryUI() {
    const prevBtn = document.getElementById('galleryPrev');
    const nextBtn = document.getElementById('galleryNext');
    const counter = document.getElementById('galleryCounter');
    const currentIndexSpan = document.getElementById('currentImageIndex');
    const totalCountSpan = document.getElementById('totalImageCount');
    const btnSetDefault = document.getElementById('btnSetDefault');
    const btnRemoveGallery = document.getElementById('btnRemoveGallery');
    const btnRemoveMain = document.getElementById('btnRemoveMain');
    const btnUploadMain = document.getElementById('btnUploadImage');

    const hasMultipleImages = galleryImages.length > 1;
    const isOnSecondaryImage = galleryImages[currentGalleryIndex] !== 0;

    if (prevBtn) prevBtn.style.display = hasMultipleImages ? 'flex' : 'none';
    if (nextBtn) nextBtn.style.display = hasMultipleImages ? 'flex' : 'none';
    if (counter) counter.style.display = hasMultipleImages ? 'block' : 'none';
    if (currentIndexSpan) currentIndexSpan.textContent = currentGalleryIndex + 1;
    if (totalCountSpan) totalCountSpan.textContent = galleryImages.length;

    // Upload button is always visible
    if (btnUploadMain) btnUploadMain.style.display = 'inline-block';

    if (isOnSecondaryImage) {
        if (btnSetDefault) btnSetDefault.style.display = 'inline-block';
        if (btnRemoveGallery) btnRemoveGallery.style.display = 'inline-block';
        if (btnRemoveMain) btnRemoveMain.style.display = 'none';
    } else {
        if (btnSetDefault) btnSetDefault.style.display = 'none';
        if (btnRemoveGallery) btnRemoveGallery.style.display = 'none';
        // Only show remove button if this is the only image
        if (btnRemoveMain) btnRemoveMain.style.display = hasMultipleImages ? 'none' : 'inline-block';
    }
}

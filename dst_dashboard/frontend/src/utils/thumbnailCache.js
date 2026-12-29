// Home remounts on navigation. Keep up to one page of successful, unthemed
// previews in memory because individual charts can contain large datasets.
const MAX_THUMBNAILS = 6;
const thumbnails = new Map();

export function getCachedThumbnail(experimentId) {
    return thumbnails.get(experimentId);
}

export function cacheThumbnail(experimentId, option) {
    thumbnails.set(experimentId, option);
    if (thumbnails.size > MAX_THUMBNAILS) {
        thumbnails.delete(thumbnails.keys().next().value);
    }
}

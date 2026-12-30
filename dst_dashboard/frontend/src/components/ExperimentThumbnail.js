import React, { Suspense, lazy, useEffect, useMemo, useState } from 'react';
import axios from 'axios';
import { API_BASE_URL } from '../config';
import { useInView } from '../hooks/useInView';
import { buildThumbnailOption } from '../utils/chartOptions';
import { cacheThumbnail, getCachedThumbnail } from '../utils/thumbnailCache';
import { useTheme } from '../context/ThemeContext';

const ReactECharts = lazy(() => import('echarts-for-react'));
const THUMB_HEIGHT = 152;

function ThumbnailSkeleton() {
    return (
        <div className="animate-pulse w-full" style={{ height: THUMB_HEIGHT }}>
            <div className="h-full w-full bg-base-300/60" />
        </div>
    );
}

function ThumbnailChart({ experimentId, inView }) {
    const { isDark } = useTheme();
    const [rawOption, setRawOption] = useState(() => getCachedThumbnail(experimentId));
    const [failed, setFailed] = useState(false);

    useEffect(() => {
        if (!inView || rawOption) return;
        const controller = new AbortController();
        const { signal } = controller;

        axios
            .get(`${API_BASE_URL}/experiments/${experimentId}/thumbnail`, { signal })
            .then(({ data }) => {
                if (signal.aborted) return;
                if (!data?.option) {
                    setFailed(true);
                    return;
                }
                cacheThumbnail(experimentId, data.option);
                setRawOption(data.option);
            })
            .catch(() => {
                if (!signal.aborted) setFailed(true);
            });

        return () => controller.abort();
    }, [experimentId, inView, rawOption]);

    const option = useMemo(
        () => (inView && rawOption ? buildThumbnailOption(rawOption, isDark) : null),
        [inView, rawOption, isDark]
    );

    if (failed) {
        return (
            <div className="h-full w-full flex items-center justify-center text-base-content-tertiary">
                <i className="bi bi-bar-chart-line text-2xl" role="img" aria-label="Preview unavailable" />
            </div>
        );
    }
    if (!option) return <ThumbnailSkeleton />;

    return (
        <Suspense fallback={<ThumbnailSkeleton />}>
            <ReactECharts
                option={option}
                style={{ height: THUMB_HEIGHT, width: '100%' }}
                opts={{ renderer: 'canvas' }}
                notMerge={true}
                lazyUpdate={true}
            />
        </Suspense>
    );
}

function ExperimentThumbnail({ experimentId }) {
    const [ref, inView] = useInView();

    return (
        <div ref={ref} className="bg-base-100 border-b border-base-100 shrink-0 overflow-hidden" style={{ height: THUMB_HEIGHT }}>
            <ThumbnailChart key={experimentId} experimentId={experimentId} inView={inView} />
        </div>
    );
}

export default ExperimentThumbnail;

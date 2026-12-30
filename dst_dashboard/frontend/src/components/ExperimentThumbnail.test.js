import React from 'react';
import { act, render, screen } from '@testing-library/react';
import axios from 'axios';
import { useTheme } from '../context/ThemeContext';
import ExperimentThumbnail from './ExperimentThumbnail';

jest.mock('axios', () => ({ get: jest.fn() }));
jest.mock('../config', () => ({ API_BASE_URL: '' }));
jest.mock('../context/ThemeContext', () => ({ useTheme: jest.fn() }));
jest.mock('echarts-for-react', () => ({ option }) => <span>{option.series[0].name}</span>);

function response(name) {
    return { data: { option: { series: [{ name, data: [1, 2] }] } } };
}

beforeEach(() => {
    useTheme.mockReturnValue({ isDark: false });
});

test('six cards request just one thumbnail each and reuse them on theme changes and remounts', async () => {
    const ids = ['a', 'b', 'c', 'd', 'e', 'f'];
    axios.get.mockImplementation(async (url) => response(url));
    const cards = () => (
        <React.StrictMode>
            {ids.map((id) => <ExperimentThumbnail key={id} experimentId={id} />)}
        </React.StrictMode>
    );

    const { rerender, unmount } = render(cards());
    expect(await screen.findAllByText(/thumbnail/)).toHaveLength(6);
    expect(axios.get.mock.calls.map(([url]) => url)).toEqual(
        ids.map((id) => `/experiments/${id}/thumbnail`)
    );

    useTheme.mockReturnValue({ isDark: true });
    rerender(cards());
    unmount();
    render(cards());
    expect(screen.getAllByText(/thumbnail/)).toHaveLength(6);
    expect(axios.get).toHaveBeenCalledTimes(6);
});

test('waits until the card approaches the viewport', async () => {
    let notify;
    window.IntersectionObserver = class {
        constructor(callback) { notify = callback; }
        observe() {}
        disconnect() {}
    };
    try {
        axios.get.mockResolvedValue(response('Visible chart'));
        render(<ExperimentThumbnail experimentId="offscreen" />);
        expect(axios.get).not.toHaveBeenCalled();
        act(() => notify([{ isIntersecting: true }]));
        expect(await screen.findByText('Visible chart')).toBeTruthy();
    } finally {
        delete window.IntersectionObserver;
    }
});

test('ignores a late response after navigation and does not cache it', async () => {
    let finish;
    axios.get.mockImplementationOnce(() => new Promise((resolve) => { finish = resolve; }));
    const { unmount } = render(<ExperimentThumbnail experimentId="interrupted" />);
    const { signal } = axios.get.mock.calls[0][1];
    unmount();
    expect(signal.aborted).toBe(true);
    await act(async () => finish(response('Stale chart')));

    axios.get.mockResolvedValue(response('Fresh chart'));
    render(<ExperimentThumbnail experimentId="interrupted" />);
    expect(await screen.findByText('Fresh chart')).toBeTruthy();
});

test('switches charts when a card is reused for another experiment', async () => {
    axios.get.mockResolvedValueOnce(response('First')).mockResolvedValueOnce(response('Second'));
    const { rerender } = render(<ExperimentThumbnail experimentId="first" />);
    expect(await screen.findByText('First')).toBeTruthy();
    rerender(<ExperimentThumbnail experimentId="second" />);
    expect(screen.queryByText('First')).toBeNull();
    expect(await screen.findByText('Second')).toBeTruthy();
});

test.each(['missing', 'error'])('shows a placeholder and retries on remount (%s)', async (id) => {
    if (id === 'missing') axios.get.mockResolvedValueOnce({ data: { option: null } });
    else axios.get.mockRejectedValueOnce(new Error('Network error'));

    const { unmount } = render(<ExperimentThumbnail experimentId={id} />);
    expect(await screen.findByRole('img', { name: 'Preview unavailable' })).toBeTruthy();
    unmount();

    axios.get.mockResolvedValue(response('Recovered chart'));
    render(<ExperimentThumbnail experimentId={id} />);
    expect(await screen.findByText('Recovered chart')).toBeTruthy();
});

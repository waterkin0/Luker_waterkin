import fs from 'node:fs';
import { join } from 'node:path';
import { test, expect } from '@playwright/test';
import { SCRATCH_ROOT, startServer, tearDownServer } from '../_lib/server.js';
import { startMockLLM } from '../_lib/mockLLM.js';
import { appendConnectionProfile, bootstrapCustomBackend, markOnboarded } from '../_lib/fixtures.js';
import { awaitMainUI, closeExtensionsDrawer, openExtensionsDrawer, openInlineDrawer, selectCharacterByName, sendMessageAndAwaitReply } from '../_lib/page.js';

const helperInstalled = fs.existsSync(new URL('../../../public/scripts/extensions/third-party/JS-Slash-Runner/dist/index.js', import.meta.url));
const reply = [
    'Two choices follow.',
    '```html\n<html><body><p>first-card-marker</p></body></html>\n```',
    '```html\n<html><body><input id="choice" value="original"></body></html>\n```',
    '<style>.lilith-contract-wrap-0520f{color:#ffd54f}</style>\n<div class="lilith-contract-wrap-0520f">命定契约·三选一</div>',
].join('\n\n');

async function addGlobalRule(page, name, search, replacement, display) {
    await openExtensionsDrawer(page);
    await openInlineDrawer(page, 'regex_container');
    await page.locator('#open_regex_editor').click();
    const editor = page.locator('.popup:visible').last();
    await editor.locator('.regex_script_name').fill(name);
    await editor.locator('.find_regex').fill(search);
    await editor.locator('.regex_replace_string').fill(replacement);
    await editor.locator('input[name="replace_position"][value="2"]').check();
    await editor.locator('input[name="only_format_display"]').setChecked(display);
    await editor.locator('input[name="only_format_prompt"]').setChecked(!display);
    await editor.locator('.popup-button-ok').first().click();
    await editor.waitFor({ state: 'detached' });
    await expect.poll(() => page.evaluate(scriptName => window.Luker.getContext().extensionSettings.regex.some(rule => rule.scriptName === scriptName), name)).toBe(true);
    await closeExtensionsDrawer(page);
}

test('updates one embedded card while retaining the other iframe and the floor', async ({ page }) => {
    test.skip(!helperInstalled, 'Requires the installed and built JS-Slash-Runner extension');
    test.setTimeout(180_000);
    const mock = await startMockLLM({ scriptedReplies: [reply] });
    let server;
    try {
        const dataRoot = fs.mkdtempSync(join(SCRATCH_ROOT, 'render-'));
        server = await startServer({
            batchKey: 'extensions',
            scenarioId: '137-incremental-render',
            useExistingDataRoot: dataRoot,
            extraConfig: { 'extensions.autoUpdate': false, 'extensions.models.autoDownload': false },
        });
        markOnboarded({ dataRoot: server.dataRoot });
        bootstrapCustomBackend({ dataRoot: server.dataRoot, baseURL: mock.baseURL, stream: false });
        appendConnectionProfile({ dataRoot: server.dataRoot, baseURL: mock.baseURL });
        await page.route('**/api/extensions/discover', async route => {
            const response = await route.fetch();
            const extensions = (await response.json()).filter(({ name }) => name !== 'stable-diffusion' && (!name.startsWith('third-party/') || name === 'third-party/JS-Slash-Runner'));
            await route.fulfill({ response, json: extensions });
        });
        await page.route('https://**/*', route => route.fulfill({ body: '' }));
        await awaitMainUI(page, server.baseURL);
        await expect(page.locator('#tavern_helper')).toBeAttached();
        await selectCharacterByName(page, 'Seraphina');
        await sendMessageAndAwaitReply(page, 'Show the choices.');

        const floor = page.locator('#chat > .mes.last_mes');
        const iframes = floor.locator('iframe[id^="TH-message--"]');
        await expect(iframes).toHaveCount(2);
        const choice = iframes.nth(1).contentFrame().locator('#choice');
        await choice.fill('selected');
        await floor.evaluate(element => {
            const context = window.Luker.getContext();
            const frames = [...element.querySelectorAll('iframe[id^="TH-message--"]')];
            const state = { floor: element, frames, changed: [] };
            context.eventSource.on(context.eventTypes.CHAT_MESSAGES_REFORMATTED, ids => state.changed.push(ids));
            window.regexRenderTest = state;
        });

        await addGlobalRule(page, 'prompt-only', '/first-card-marker/g', 'prompt replacement', false);
        await expect(iframes.nth(0).contentFrame().locator('body')).toHaveText('first-card-marker');
        await expect(choice).toHaveValue('selected');
        expect(await page.evaluate(() => window.regexRenderTest.changed)).toEqual([]);

        await addGlobalRule(page, 'display-no-match', '/absent-card-marker/g', 'unused', true);
        await expect(choice).toHaveValue('selected');
        expect(await page.evaluate(() => window.regexRenderTest.changed)).toEqual([]);

        await addGlobalRule(page, 'display-one-card', '/first-card-marker/g', 'updated choice', true);
        await expect(iframes.nth(0).contentFrame().locator('body')).toHaveText('updated choice');
        await expect(choice).toHaveValue('selected');
        const result = await floor.evaluate(element => {
            const { floor, frames, changed } = window.regexRenderTest;
            const current = [...element.querySelectorAll('iframe[id^="TH-message--"]')];
            return { sameFloor: element === floor, firstReplaced: current[0] !== frames[0], secondRetained: current[1] === frames[1], changed };
        });
        expect(result).toEqual({ sameFloor: true, firstReplaced: true, secondRetained: true, changed: [[Number(await floor.getAttribute('mesid'))]] });

        const contract = floor.getByText('命定契约·三选一', { exact: true });
        await expect(contract).toHaveCSS('color', 'rgb(255, 213, 79)');
        await floor.evaluate(async element => {
            const { chat, updateMessageBlock } = await import('/script.js');
            const id = Number(element.getAttribute('mesid'));
            const message = chat[id];
            message.extra.display_text = '<风格>.lilith-contract-wrap-0520f{颜色:#ffd54f}</风格>\n<div class="lilith-contract-wrap-0520f">命定契约·三选一</div>';
            updateMessageBlock(id, message);
        });
        await expect(contract).not.toHaveCSS('color', 'rgb(255, 213, 79)');
        await floor.locator('.extraMesButtonsHint').click();
        await floor.locator('.mes_translate').click();
        await expect(contract).toHaveCSS('color', 'rgb(255, 213, 79)');
    } finally {
        if (server) await tearDownServer(server);
        await mock.stop();
    }
});

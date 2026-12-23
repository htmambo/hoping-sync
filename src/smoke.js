void (async () => {
  const element = id => document.getElementById(id);
  const action = name => document.querySelector(`[data-action="${name}"]`);
  function setTheme(value) {
    element('theme').value = value;
    element('theme').dispatchEvent(new Event('change'));
    return getComputedStyle(document.documentElement).backgroundColor;
  }
  async function until(condition) {
    for (let attempt = 0; attempt < 70; attempt++) {
      if (condition()) return;
      await new Promise(resolve => setTimeout(resolve, 100));
    }
    throw new Error(element('status').textContent);
  }
  const saved = () => element('propagate').checked && element('propagate').disabled &&
    element('taskName').value === '双向自测' && element('tasks').textContent.includes('传播删除');
  const hostname = await window.__TAURI__.core.invoke('device_name');
  const tasks = await window.__TAURI__.core.invoke('list_tasks');
  if (tasks.length) {
    const restored = element('theme').value === 'dark' && document.documentElement.dataset.theme === 'dark';
    setTheme(sessionStorage.getItem('smokeTheme') || 'system');
    sessionStorage.removeItem('smokeTheme');
    if (!restored) return;
    await until(saved);
    const customDevice = sessionStorage.getItem('smokeDevice');
    sessionStorage.removeItem('smokeDevice');
    if (!customDevice || tasks[0].job.device !== customDevice || element('device').value !== customDevice) return;
    if (element('automatic').checked) return;
    element('openFilters').click();
    if (!element('dotFiles').disabled || element('dotFiles').checked || !element('dotDirs').checked ||
        !element('emptyFiles').checked || element('exclude').value !== '*.bak\n.git') return;
    element('cancelFilters').click();
    element('scan').click();
    if (element('propagate').checked || element('propagate').disabled || element('taskName').value) return;
    if (element('device').value !== hostname || !element('automatic').checked) return;
    action('view').click();
    if (!saved()) return;
    action('edit').click();
    element('useDevice').click();
    if (element('device').value !== hostname || element('device').disabled) return;
    element('cancelEdit').click();
    if (!saved() || element('device').value !== customDevice) return;
    action('edit').click();
    element('useDevice').click();
    element('automatic').click();
    if (element('interval').disabled || element('scan').textContent !== '保存并预览') return;
    element('interval').value = '25';
    element('scan').click();
    await until(saved);
    const updated = await window.__TAURI__.core.invoke('list_tasks');
    if (updated.length !== 1 || updated[0].id !== tasks[0].id ||
        updated[0].job.device !== hostname || updated[0].job.minutes !== 25) return;
    await until(() => action('sync'));
    if (!action('sync').textContent.includes('开启自动同步')) return;
    action('sync').click();
    element('taskConfirm').querySelector('.primary').click();
    await until(() => action('now'));
    if (!element('tasks').textContent.includes('自动同步中')) return;
    action('edit').click();
    if (!element('automatic').checked || element('scan').textContent !== '保存并自动同步') return;
    element('interval').value = '5';
    element('scan').click();
    await until(() => saved() && element('tasks').textContent.includes('每 5 分钟'));
    action('pause').click();
    await until(() => action('start'));
    if (element('automatic').checked || !element('tasks').textContent.includes('已暂停')) return;
    action('start').click();
    element('taskConfirm').querySelector('.primary').click();
    await until(() => action('now') && element('automatic').checked);
    element('showLog').click();
    await until(() => element('logRows').querySelectorAll('article').length === 4);
    const logs = element('logRows').textContent;
    if (!logs.includes('手动同步 · 双向自测') || !logs.includes('双向预览') ||
        !logs.includes('已新增 1 个文件') || !logs.includes('待新增 1 个文件')) return;
    element('history').close();
    const smark = m => { element('status').textContent = 'SMOKE-STEP ' + m; };
    smark('enter-server-tab');
    document.querySelector('input[value="server"]').click();
    if (element('serverOptions').hidden || !element('connection').hidden || element('localPath').hidden) return;
    element('srvName').value = '服务器自测';
    element('srvBundle').value = '__SRV_BUNDLE__';
    element('local').value = '__SRV_LOCAL__';
    element('srvPoll').value = '300';
    smark('click-save');
    element('scan').click();
    await until(() => element('serverTasks').textContent.includes('服务器自测'));
    smark('saved-card-visible');
    element('serverTasks').querySelector('[data-action="srv-preview"]').click();
    smark('preview-started');
    await until(() => element('serverTasks').textContent.includes('预览完成'));
    smark('preview-done');
    if (!element('serverTasks').textContent.includes('待下载 1')) return;
    element('serverTasks').querySelector('[data-action="srv-confirm"]').click();
    if (element('taskConfirm').open) element('taskConfirm').querySelector('.primary').click();
    let serverDone = null;
    for (let attempt = 0; attempt < 80; attempt++) {
      const list = await window.__TAURI__.core.invoke('list_server_tasks');
      const task = list.find(item => item.job.name === '服务器自测');
      if (task && task.initialized && task.summary.includes('下载 1')) { serverDone = task; break; }
      await new Promise(resolve => setTimeout(resolve, 100));
    }
    if (!serverDone) throw new Error('服务器自测未完成：' + element('serverTasks').textContent + ' / status=' + element('status').textContent);
    await window.__TAURI__.core.invoke('server_task_action', { id: serverDone.id, action: 'pause' });
    element('status').textContent = '单向和双向同步完成';
    return;
  }
  await until(() => hostname && element('device').value === hostname);
  document.querySelector('input[value="local"]').click();
  if (!element('connection').hidden) return;
  element('local').value = '__ROOT__/source';
  element('other').value = '__ROOT__/target';
  element('scan').click();
  for (let attempt = 0; attempt < 60 && element('copy').disabled; attempt++) {
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  if (!element('rows').textContent.includes('样例.txt')) return;
  element('copy').click();
  if (element('confirm').open) element('confirm').querySelector('.primary').click();
  await until(() => element('status').textContent.includes('复制完成：新增 1 个文件'));
  document.querySelector('input[value="both"]').click();
  element('peer').value = 'local';
  element('peer').dispatchEvent(new Event('input', { bubbles: true }));
  element('taskName').value = '双向自测';
  element('openFilters').click();
  if (!element('system').checked || !element('temporary').checked || element('emptyFiles').checked) return;
  element('emptyFiles').click();
  element('dotFiles').click();
  element('exclude').value = '*.bak\n.git';
  element('applyFilters').click();
  await new Promise(resolve => element('filters').addEventListener('close', resolve, { once: true }));
  element('device').value = `测试设备-${Date.now()}`;
  sessionStorage.setItem('smokeDevice', element('device').value);
  element('other').value = '__ROOT__/peer';
  if (!element('automatic').checked || element('scan').textContent !== '保存并预览') return;
  element('automatic').click();
  if (!element('interval').disabled || element('scan').textContent !== '保存任务') return;
  element('propagate').click();
  element('scan').click();
  element('taskConfirm').querySelector('.primary').click();
  await until(saved);
  sessionStorage.setItem('smokeTheme', element('theme').value);
  const light = setTheme('light');
  const dark = setTheme('dark');
  const system = setTheme('system');
  if (light === dark || system !== (matchMedia('(prefers-color-scheme: dark)').matches ? dark : light)) return;
  setTheme('dark');
  location.reload();
})().catch(err => {
  document.getElementById('status').textContent = 'SMOKE-ERR ' + ((err && (err.stack || err.message)) || err);
});

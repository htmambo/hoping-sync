void (async () => {
  const element = id => document.getElementById(id);
  const action = name => document.querySelector(`[data-action="${name}"]`);
  async function until(label, condition) {
    for (let attempt = 0; attempt < 100; attempt++) {
      if (condition()) return;
      await new Promise(resolve => setTimeout(resolve, 100));
    }
    throw new Error(`${label} 超时：status=${element('status').textContent} cards=${element('serverTasks').textContent}`);
  }
  function setTheme(value) {
    element('theme').value = value;
    element('theme').dispatchEvent(new Event('change'));
    return getComputedStyle(document.documentElement).backgroundColor;
  }
  if (!element('srvName') || !element('serverTasks') || element('job').hidden !== true || element('newTaskBtn').hidden !== false) {
    throw new Error('双向同步主界面初始应为收起的表单与可见的新建按钮');
  }
  const light = setTheme('light');
  const dark = setTheme('dark');
  const system = setTheme('system');
  if (light === dark || system !== (matchMedia('(prefers-color-scheme: dark)').matches ? dark : light)) {
    throw new Error('配色切换失败');
  }

  element('newTaskBtn').click();
  if (element('job').hidden || !element('newTaskBtn').hidden) throw new Error('点击新建任务后表单未展开');
  element('srvName').value = '双向自测';
  element('srvBundle').value = '__SRV_BUNDLE__';
  element('local').value = '__SRV_LOCAL__';
  element('srvPoll').value = '300';
  element('scan').click();
  await until('保存任务并收起表单', () => element('serverTasks').textContent.includes('双向自测') && element('job').hidden);

  element('serverTasks').querySelector('[data-action="srv-edit"]').click();
  if (element('job').hidden || element('srvName').value !== '双向自测' || element('formTitle').textContent !== '修改任务配置') {
    throw new Error('点击修改配置后表单未按原配置展开');
  }
  element('cancelTaskForm').click();
  if (!element('job').hidden || element('newTaskBtn').hidden || element('srvName').value !== '') {
    throw new Error('取消编辑后表单未收起或未重置');
  }

  element('serverTasks').querySelector('[data-action="srv-preview"]').click();
  await until('只读预览', () => element('serverTasks').textContent.includes('预览完成'));
  if (!element('serverTasks').textContent.includes('待下载 1')) throw new Error('预览缺少待下载文件');
  element('serverTasks').querySelector('[data-action="srv-confirm"]').click();
  if (element('taskConfirm').open) element('taskConfirm').querySelector('.primary').click();

  let task = null;
  for (let attempt = 0; attempt < 100; attempt++) {
    const list = await window.__TAURI__.core.invoke('list_server_tasks');
    task = list.find(item => item.job.name === '双向自测') || null;
    if (task && task.initialized && task.auto_running && task.summary.includes('下载 1')) break;
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  if (!task || !task.initialized || !task.auto_running || !task.summary.includes('下载 1')) {
    throw new Error('首次同步未完成：' + JSON.stringify(task));
  }

  await window.__TAURI__.core.invoke('server_task_action', { id: task.id, action: 'pause' });
  await until('暂停后手动按钮出现', () => action('srv-once'));
  document.body.dataset.smokeDeleteReady = '1';
  await until('本机测试文件删除', () => document.body.dataset.smokeFileDeleted === '1');
  delete document.body.dataset.smokeDeleteReady;
  action('srv-once').click();

  for (let attempt = 0; attempt < 100; attempt++) {
    const list = await window.__TAURI__.core.invoke('list_server_tasks');
    const current = list.find(item => item.id === task.id);
    const del = current && current.recent_files.find(f => f.direction === 'del_up' && f.rev > 0 && f.time > 0 && f.source);
    if (del && element('serverTasks').textContent.includes('删除↑') && element('serverTasks').querySelector('.srvRecentCommit')) break;
    await new Promise(resolve => setTimeout(resolve, 100));
    if (attempt === 99) throw new Error('未在最近记录中看到本机删除：' + element('serverTasks').textContent);
  }

  element('showLog').click();
  await until('同步日志包含删除记录', () => element('logRows').textContent.includes('双向同步 · 双向自测') && element('logRows').textContent.includes('本机删除已同步'));
  element('history').close();
  element('status').textContent = '双向同步自测完成';
})().catch(err => {
  document.getElementById('status').textContent = 'SMOKE-ERR ' + (err && err.message ? err.message : String(err));
});

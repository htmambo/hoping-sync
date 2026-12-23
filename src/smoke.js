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

  const version = await window.__TAURI__.core.invoke('app_version');
  await until('功能描述后显示版本号', () => element('appDesc').textContent.includes(`v${version}`));
  if (!/^\d+\.\d+\.\d+$/.test(version)) throw new Error('客户端版本号格式异常：' + version);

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

  document.body.dataset.smokeSeedReady = '1';
  await until('批量文件已播种', () => document.body.dataset.smokeSeeded === '1');
  delete document.body.dataset.smokeSeedReady;
  action('srv-once').click();
  let bulkSynced = false;
  for (let attempt = 0; attempt < 100; attempt++) {
    const list = await window.__TAURI__.core.invoke('list_server_tasks');
    const current = list.find(item => item.id === task.id);
    if (current && !current.busy && current.recent_files.length >= 25) { bulkSynced = true; break; }
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  if (!bulkSynced) throw new Error('批量 25 条同步记录未生成');
  await until('默认只加载前 20 条', () => {
    const b = element('serverTasks').querySelector('.srvRecent');
    const more = b && b.querySelector('.srvRecentMore');
    return b && b.querySelectorAll('.rtPathTable tbody tr').length === 20
      && b.querySelectorAll('.rtMetaTable tbody tr').length === 20 && more && !more.hidden;
  });
  const scrollBox = element('serverTasks').querySelector('.srvRecentBody');
  scrollBox.scrollTop = scrollBox.scrollHeight;
  scrollBox.dispatchEvent(new Event('scroll'));
  await until('上下滚动加载更多记录', () => element('serverTasks').querySelectorAll('.srvRecent .rtPathTable tbody tr').length >= 25
    && element('serverTasks').querySelectorAll('.srvRecent .rtMetaTable tbody tr').length >= 25);
  await until('长路径仅在文件路径列产生横向滚动', () => {
    const outer = element('serverTasks').querySelector('.srvRecent');
    const pathScroll = element('serverTasks').querySelector('.srvRecentPathScroll');
    return outer && pathScroll && getComputedStyle(outer).overflowX === 'hidden'
      && pathScroll.scrollWidth > pathScroll.clientWidth;
  });
  const pathScroller = element('serverTasks').querySelector('.srvRecentPathScroll');
  pathScroller.scrollLeft = pathScroller.scrollWidth;
  pathScroller.dispatchEvent(new Event('scroll'));
  await until('文件路径横向滚动且其余列位置固定', () => {
    const currentPath = element('serverTasks').querySelector('.srvRecentPathScroll');
    const outer = element('serverTasks').querySelector('.srvRecent');
    const metaTable = outer && outer.querySelector('.rtMetaTable');
    const headInner = outer && outer.querySelector('.rtHeadPathInner');
    const firstRow = currentPath && currentPath.querySelector('tbody tr');
    if (!currentPath || !metaTable || !headInner || !firstRow || !(currentPath.scrollLeft > 0) || outer.scrollLeft !== 0) return false;
    const metaGapRight = outer.getBoundingClientRect().right - metaTable.getBoundingClientRect().right;
    const headShift = headInner.getBoundingClientRect().left - headInner.parentElement.getBoundingClientRect().left;
    return Math.abs(metaGapRight - 1) <= 2
      && firstRow.getBoundingClientRect().left < currentPath.getBoundingClientRect().left
      && Math.abs(headShift + currentPath.scrollLeft) <= 1;
  });

  const resizeBox = element('serverTasks').querySelector('.srvRecent');
  const sourceTh = resizeBox.querySelectorAll('.srvRecentHead .rtMetaTable thead th')[1];
  const sourceGrip = sourceTh.querySelector('.rtColResizer.left');
  const beforeSourceW = sourceTh.getBoundingClientRect().width;
  const dxResize = beforeSourceW < 300 ? -24 : 24;
  const startGripX = sourceGrip.getBoundingClientRect().left + 4;
  sourceGrip.dispatchEvent(new PointerEvent('pointerdown', { bubbles: true, clientX: startGripX, pointerId: 1 }));
  window.dispatchEvent(new PointerEvent('pointermove', { bubbles: true, clientX: startGripX + dxResize, pointerId: 1 }));
  window.dispatchEvent(new PointerEvent('pointerup', { bubbles: true, pointerId: 1 }));
  await until('拖动调整来源列宽生效并保存', () => {
    const b = element('serverTasks').querySelector('.srvRecent');
    const thW = b.querySelectorAll('.srvRecentHead .rtMetaTable thead th')[1].getBoundingClientRect().width;
    const tdW = b.querySelectorAll('.srvRecentBodyRow .rtMetaTable tbody tr:first-child td')[1].getBoundingClientRect().width;
    const saved = JSON.parse(localStorage.getItem('recentMetaColWidthsV1') || 'null');
    return Math.abs(thW - (beforeSourceW - dxResize)) <= 1.5 && Math.abs(tdW - (beforeSourceW - dxResize)) <= 1.5
      && saved && Math.abs(saved[1] - (beforeSourceW - dxResize)) <= 1;
  });
  sourceGrip.dispatchEvent(new MouseEvent('dblclick', { bubbles: true }));
  await until('双击恢复默认列宽', () => {
    const b = element('serverTasks').querySelector('.srvRecent');
    return Math.abs(b.querySelectorAll('.srvRecentHead .rtMetaTable thead th')[1].getBoundingClientRect().width - 120) <= 1;
  });

  document.body.dataset.smokeDeleteReady = '1';
  await until('本机测试文件删除', () => document.body.dataset.smokeFileDeleted === '1');
  delete document.body.dataset.smokeDeleteReady;
  action('srv-once').click();

  for (let attempt = 0; attempt < 100; attempt++) {
    const list = await window.__TAURI__.core.invoke('list_server_tasks');
    const current = list.find(item => item.id === task.id);
    const del = current && current.recent_files.find(f => f.direction === 'del_up' && f.rev > 0 && f.time > 0 && f.source);
    const box = element('serverTasks').querySelector('.srvRecent');
    if (del && box && box.querySelectorAll('.rtMetaTable thead th').length === 4
      && box.querySelector('.rtHeadPathInner')?.textContent === '文件路径'
      && box.querySelector('.rtMetaTable tbody tr .rtAct.del')
      && box.querySelectorAll('.rtMetaTable tbody tr').length === box.querySelectorAll('.rtPathTable tbody tr').length
      && box.querySelectorAll('.rtPathTable tbody tr').length > 0
      && box.querySelectorAll('.rtPathTable tbody tr:first-child td').length === 1
      && box.querySelectorAll('.rtMetaTable tbody tr:first-child td').length === 4) {
      const pathScroll = box.querySelector('.srvRecentPathScroll');
      if (pathScroll && getComputedStyle(pathScroll).overflowX === 'auto' && getComputedStyle(box).overflowX === 'hidden') break;
    }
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

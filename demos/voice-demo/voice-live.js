const enrollmentLines = [
  'Hôm nay tôi muốn kiểm tra tiến độ của bản nộp.',
  'Nhắc tôi xem lại bản cài đặt trước buổi họp chiều nay.',
  'Sau khi sửa xong, hãy kiểm tra lại kết quả bản dựng.',
];

const maxFrames = 300;
const frameSamples = 320;
const inboxHints = {
  not_configured: 'HUD chưa kết nối với inbox VISION.',
  empty: 'Không có thẻ chặn đang hoạt động cho bản nộp.',
  ambiguous: 'Có nhiều thẻ chặn cho bản nộp. Cần chọn trong inbox.',
  incomplete: 'Inbox có thêm thẻ ngoài phạm vi tra cứu. Chưa xác định được thẻ cần mở.',
  stale: 'Bằng chứng đã đổi. Chờ inbox cập nhật rồi thử lại.',
  unavailable: 'Không đọc được inbox VISION. Kiểm tra backend local và quyền đọc.',
};

function pcm(frames) {
  const view = new DataView(new ArrayBuffer(frames.length * frameSamples * 2));
  let offset = 0;
  for (const frame of frames) {
    for (const sample of frame) {
      view.setInt16(offset, Math.round(Math.max(-1, Math.min(1, sample)) * 32767), true);
      offset += 2;
    }
  }
  return new Uint8Array(view.buffer);
}

function base64(bytes) {
  let text = '';
  for (let index = 0; index < bytes.length; index += 8192) {
    text += String.fromCharCode(...bytes.subarray(index, index + 8192));
  }
  return btoa(text);
}

async function post(path, body, type, signal, headers = {}) {
  const response = await fetch(`/api/${path}`, {
    method: 'POST', headers: { 'Content-Type': type, ...headers }, body, signal,
  });
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'Yêu cầu local thất bại.');
  return data;
}

export async function start(render) {
  const response = await fetch('/api/profile');
  if (!response.ok) throw new Error('Không đọc được cấu hình local.');
  const profile = await response.json();
  const enroll = document.getElementById('enroll');
  const mic = document.getElementById('live-mic');
  const forget = document.getElementById('forget');
  const note = document.getElementById('note');
  const inboxCard = document.getElementById('inbox-card');

  function showInbox(inbox) {
    inboxCard.hidden = true;
    if (inbox.status !== 'opened') return inboxHints[inbox.status] || inboxHints.unavailable;
    const card = inbox.card;
    document.getElementById('inbox-build').textContent = `${card.artifact} · Revision ${card.revision} · Build lỗi`;
    document.getElementById('inbox-source').textContent = `Nguồn ${card.source} · Sự kiện ${card.event}`;
    document.getElementById('inbox-time').textContent = `Đối chiếu lúc ${new Date(card.as_of).toLocaleString('vi-VN')}`;
    inboxCard.hidden = false;
    return 'Đã mở thẻ chặn bản nộp.';
  }

  let enrolled = profile.enrolled;
  let input = null;
  let mode = null;
  let generation = 0;
  let enrollment = [];
  let frames = [];
  let preRoll = [];
  let quiet = 0;
  let loud = 0;
  let recording = false;
  let busy = false;
  let request = null;
  let session = '';
  let awakeUntil = 0;
  let wakeTimer;
  let sampleTimer;

  function buttons() {
    enroll.hidden = enrolled;
    enroll.disabled = busy || (mode === 'enroll' && !recording);
    enroll.textContent = recording ? 'Dừng thu mẫu' : enrollment.length ? 'Thu câu tiếp theo' : 'Đăng ký giọng';
    mic.hidden = !enrolled && mode !== 'enroll';
    mic.textContent = mode ? 'Tắt mic' : 'Bật mic';
    mic.disabled = busy && !mode;
    forget.hidden = !enrolled;
    forget.disabled = Boolean(mode || busy);
  }

  function ready(message) {
    render('muted', enrolled ? 'Mic đang tắt' : 'Đăng ký giọng của bạn', message || (enrolled
      ? `Bật mic rồi nói “${profile.wake}”.`
      : 'Đọc ba câu mẫu để VISION nhận giọng của bạn.'));
    buttons();
  }

  function resetFrames() {
    frames = [];
    preRoll = [];
    loud = quiet = 0;
  }

  function closeMic() {
    generation++;
    mode = null;
    clearTimeout(wakeTimer);
    clearTimeout(sampleTimer);
    awakeUntil = 0;
    request?.abort();
    request = null;
    if (input) {
      input.node?.disconnect();
      input.stream?.getTracks().forEach(track => track.stop());
      if (input.context.state !== 'closed') void input.context.close().catch(() => {});
      input = null;
    }
    recording = busy = false;
    resetFrames();
  }

  async function openMic(nextMode) {
    mode = nextMode;
    const turn = ++generation;
    buttons();
    try {
      const context = new AudioContext({ sampleRate: 16000 });
      input = { context };
      await context.resume();
      if (generation !== turn) return false;
      const stream = await navigator.mediaDevices.getUserMedia({
        audio: { channelCount: 1, echoCancellation: true, noiseSuppression: true, autoGainControl: false },
      });
      if (generation !== turn) {
        stream.getTracks().forEach(track => track.stop());
        return false;
      }
      input.stream = stream;
      stream.getAudioTracks()[0].addEventListener('ended', () => {
        if (generation !== turn) return;
        closeMic();
        ready('Mic không còn sẵn sàng.');
      });
      await context.audioWorklet.addModule('/voice-worklet.js');
      if (generation !== turn) return false;
      if (context.sampleRate !== 16000) throw new Error('Tần số mic không được hỗ trợ.');
      const node = new AudioWorkletNode(context, 'vision-voice-frames');
      input.node = node;
      node.port.onmessage = ({ data }) => {
        if (generation === turn) handleFrame(data);
      };
      const silence = context.createGain();
      silence.gain.value = 0;
      context.createMediaStreamSource(stream).connect(node).connect(silence).connect(context.destination);
      return true;
    } catch {
      if (generation !== turn) return false;
      closeMic();
      ready('Không mở được mic. Kiểm tra quyền mic trong trình duyệt.');
      return false;
    }
  }

  function waiting(title = `“${profile.wake}”`, hint = 'VISION đang chờ câu gọi.') {
    render('waiting', title, hint);
  }

  async function recognize(clip) {
    busy = true;
    const turn = generation;
    const wasAwake = Date.now() < awakeUntil;
    const aborter = new AbortController();
    request = aborter;
    if (wasAwake) render('thinking', 'Đang kiểm tra giọng', 'VISION đang xử lý câu vừa nghe.');
    try {
      const data = await post('utterance', clip, 'application/octet-stream', aborter.signal,
        { 'X-Vision-Session': session });
      if (generation !== turn) return;
      if (data.outcome === 'awake') {
        clearTimeout(wakeTimer);
        awakeUntil = Date.now() + data.seconds * 1000;
        render('listening', 'Đã khớp giọng', `Nói câu tiếp theo trong ${data.seconds} giây.`);
        wakeTimer = setTimeout(() => waiting(), data.seconds * 1000);
      } else if (data.outcome === 'accepted') {
        clearTimeout(wakeTimer);
        awakeUntil = 0;
        const hint = data.inbox ? showInbox(data.inbox) : `Đã khớp giọng. Nói “${profile.wake}” để tiếp tục.`;
        render('accepted', data.transcript, hint);
      } else if (data.outcome === 'no_profile') {
        enrolled = false;
        closeMic();
        ready('Mẫu giọng đã được xóa.');
      } else if (Date.now() < awakeUntil) {
        render('listening', 'Chưa nhận câu nói', data.outcome === 'speaker_mismatch'
          ? 'Giọng chưa khớp mẫu đã đăng ký.' : 'Hãy nói rõ và dài hơn.');
      } else if (data.outcome === 'speaker_mismatch') {
        waiting('Giọng chưa khớp', 'Hãy thử lại với giọng đã đăng ký.');
      } else if (wasAwake) {
        waiting();
      }
    } catch (error) {
      if (generation !== turn) return;
      closeMic();
      ready(error.message);
    } finally {
      if (generation === turn) {
        request = null;
        busy = false;
      }
    }
  }

  function handleFrame(frame) {
    if (mode === 'enroll') {
      if (recording && frames.length < maxFrames) frames.push(frame);
      return;
    }
    if (mode !== 'wake' || busy) return;
    const rms = Math.sqrt(frame.reduce((sum, sample) => sum + sample * sample, 0) / frame.length);
    const audible = rms >= .008;
    if (!frames.length) {
      preRoll.push(frame);
      if (preRoll.length > 8) preRoll.shift();
      loud = audible ? loud + 1 : 0;
      if (loud >= 3) frames = [...preRoll];
    } else {
      frames.push(frame);
      quiet = audible ? 0 : quiet + 1;
      if (quiet >= 28 || frames.length >= maxFrames) {
        const clip = pcm(frames);
        resetFrames();
        void recognize(clip);
      }
    }
  }

  async function finishSample() {
    if (!recording) return;
    const sample = pcm(frames);
    closeMic();
    if (sample.length < 16000 * 2 * 2) {
      const line = enrollmentLines[enrollment.length];
      render('muted', line, 'Đoạn thu quá ngắn. Hãy đọc trọn câu rồi dừng thu.');
      buttons();
      return;
    }
    enrollment.push(sample);
    if (enrollment.length < 3) {
      render('muted', enrollmentLines[enrollment.length], `Đã thu ${enrollment.length}/3 mẫu.`);
      buttons();
      return;
    }
    busy = true;
    buttons();
    render('thinking', 'Đang lưu mẫu giọng', 'VISION chỉ lưu đặc trưng giọng trên máy.');
    try {
      await post('enroll', JSON.stringify(enrollment.map(base64)), 'application/json');
      enrolled = true;
      ready('Đã đăng ký giọng. Bật mic để thử câu gọi.');
    } catch (error) {
      ready(error.message);
    } finally {
      enrollment = [];
      busy = false;
      buttons();
    }
  }

  enroll.addEventListener('click', async () => {
    if (recording) return finishSample();
    const line = enrollmentLines[enrollment.length];
    render('muted', line, 'Đang mở mic để thu mẫu.');
    if (!await openMic('enroll')) return;
    recording = true;
    buttons();
    render('listening', line, 'Đọc trọn câu, rồi bấm Dừng thu mẫu.');
    sampleTimer = setTimeout(finishSample, 6000);
  });

  mic.addEventListener('click', async () => {
    if (mode) {
      closeMic();
      enrollment = [];
      ready();
      return;
    }
    render('muted', 'Đang bật mic', 'Cho phép trình duyệt truy cập mic để thử câu gọi.');
    session = crypto.randomUUID().replaceAll('-', '');
    if (await openMic('wake')) waiting();
  });

  forget.addEventListener('click', async () => {
    if (!confirm('Xóa mẫu giọng đã lưu trên máy?')) return;
    busy = true;
    buttons();
    try {
      await post('forget', '{}', 'application/json');
      enrolled = false;
      inboxCard.hidden = true;
      ready('Đã xóa mẫu giọng.');
    } catch (error) {
      ready(error.message);
    } finally {
      busy = false;
      buttons();
    }
  });

  window.addEventListener('pagehide', closeMic);
  document.getElementById('inbox-close').addEventListener('click', () => {
    inboxCard.hidden = true;
    mic.focus();
  });
  note.textContent = 'Xử lý trên máy · Chỉ lưu mẫu đặc trưng giọng';
  ready();
}

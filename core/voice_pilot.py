"""Local voice pilot using pinned models; default synthetic WAVs, no microphone."""
import argparse,json,os,pathlib,re,time,unicodedata,wave,sys
from fast_chat import Chat

ROOT=pathlib.Path(__file__).resolve().parent.parent
ASR=ROOT/"models"/"faster-whisper-tiny"
TTS=ROOT/"models"/"piper-vi"/"vi_VN-vais1000-medium.onnx"
FIXTURES=[
    "Ch\u00e0o b\u1ea1n, b\u1ea1n t\u00ean l\u00e0 g\u00ec?",
    "Hai c\u1ed9ng ba b\u1eb1ng bao nhi\u00eau?",
    "Cu\u1ed9c h\u1ecdp l\u00fac ba gi\u1edd chi\u1ec1u. M\u1ea5y gi\u1edd h\u1ecdp?"
]
def normalized_words(text):
    return re.findall(r"[^\W_]+",unicodedata.normalize("NFC",text).casefold(),re.UNICODE)
def word_error_rate(ref,hyp):
    a,b=normalized_words(ref),normalized_words(hyp)
    prev=list(range(len(b)+1))
    for i,x in enumerate(a,1):
        row=[i]
        for j,y in enumerate(b,1): row.append(min(row[-1]+1,prev[j]+1,prev[j-1]+(x!=y)))
        prev=row
    return prev[-1]/max(1,len(a))
def validate_transcript(text):
    text=text.strip()
    if not text or len(text)>400:raise ValueError("No usable bounded transcript")
    return text
def synth(voice,text,path):
    start=time.perf_counter()
    with wave.open(str(path),"wb") as f:voice.synthesize_wav(text,f)
    with wave.open(str(path),"rb") as f:
        duration=f.getnframes()/f.getframerate()
    if duration<=0:raise RuntimeError("Empty audio")
    return round(time.perf_counter()-start,4),round(duration,4)
def wav_to_16k(path):
    import numpy as np
    with wave.open(str(path),"rb") as f:
        rate=f.getframerate();n=f.getnframes()
        if f.getnchannels()!=1 or f.getsampwidth()!=2 or not 8000<=rate<=48000 or not 0<n<=30*rate:
            raise ValueError("Expected mono PCM16 WAV, at most 30s")
        data=np.frombuffer(f.readframes(n),dtype="<i2").astype(np.float32)/32768
    if len(data)!=n:raise ValueError("Truncated WAV")
    if rate==16000:return data
    # Short pilot recordings only; explicit resampling bypasses PyAV file decoder.
    return np.interp(np.arange(round(n*16000/rate))*rate/16000,np.arange(n),data).astype(np.float32)

def transcribe(asr,path):
    start=time.perf_counter()
    segments,_=asr.transcribe(wav_to_16k(path),language="vi",beam_size=1,temperature=0,condition_on_previous_text=False,vad_filter=False)
    text=" ".join(s.text.strip() for s in segments).strip()
    return validate_transcript(text),round(time.perf_counter()-start,4)

def load_zipformer(num_threads=3):
    import sherpa_onnx
    folder = ROOT / "models" / "sherpa-onnx-zipformer-vi-30M-int8-2026-02-09"
    return sherpa_onnx.OfflineRecognizer.from_transducer(
        encoder=str(folder / "encoder.int8.onnx"), decoder=str(folder / "decoder.onnx"),
        joiner=str(folder / "joiner.int8.onnx"), tokens=str(folder / "tokens.txt"),
        num_threads=num_threads, provider="cpu", decoding_method="greedy_search",
    )

def zipformer_text(asr, samples):
    stream = asr.create_stream()
    stream.accept_waveform(16000, samples)
    asr.decode_stream(stream)
    return stream.result.text.strip()
def main():
    p=argparse.ArgumentParser()
    p.add_argument("--port",type=int)
    p.add_argument("--model")
    p.add_argument("--out-dir",type=pathlib.Path,required=True)
    p.add_argument("--speech-only",action="store_true")
    p.add_argument("--asr",choices=["tiny","base","zipformer"],default="zipformer")
    p.add_argument("--input-dir",type=pathlib.Path)
    args=p.parse_args()
    if not args.speech_only and (args.port is None or not args.model):raise ValueError("Local chat server required")
    os.environ["HF_HUB_OFFLINE"]="1"
    os.environ["TRANSFORMERS_OFFLINE"]="1"
    from piper_tts import PiperVoice
    args.out_dir.mkdir(parents=True,exist_ok=False)
    start=time.perf_counter()
    if args.asr=="zipformer":
        asr=load_zipformer()
    else:
        from faster_whisper import WhisperModel
        asr=WhisperModel(str(ASR.with_name("faster-whisper-"+args.asr)),device="cpu",compute_type="int8",cpu_threads=3,num_workers=1,local_files_only=True)
    asr_load=time.perf_counter()-start
    start=time.perf_counter()
    voice=PiperVoice.load(TTS,use_cuda=False)
    tts_load=time.perf_counter()-start
    # A deterministic synthetic fixture is not a real human speech quality evaluation.
    chat=None if args.speech_only else Chat("127.0.0.1",args.port,args.model,os.environ.get("VISION_API_KEY"))
    rows=[]
    for i,question in enumerate(FIXTURES,1):
        audio_in=(args.input_dir or args.out_dir)/f"input-{i}.wav"
        if args.input_dir:
            with wave.open(str(audio_in),"rb") as f:input_seconds=round(f.getnframes()/f.getframerate(),4)
        else: _,input_seconds=synth(voice,question,audio_in)
        route_start=time.perf_counter()
        if args.asr=="zipformer":
            t=time.perf_counter();text=validate_transcript(zipformer_text(asr,wav_to_16k(audio_in)));asr_seconds=round(time.perf_counter()-t,4)
        else: text,asr_seconds=transcribe(asr,audio_in)
        row={"fixture":question,"transcript":text,"wer":round(word_error_rate(question,text),4),"input_audio_s":input_seconds,"asr_s":asr_seconds}
        if chat:
            result=chat.reply(text)
            tts_seconds,output_seconds=synth(voice,result["answer"],args.out_dir/f"reply-{i}.wav")
            row.update({"answer":result["answer"],"llm_ttft_s":result["ttft_s"],"llm_total_s":result["total_s"],"tts_s":tts_seconds,"output_audio_s":output_seconds,"end_to_audio_ready_s":round(time.perf_counter()-route_start,4)})
        rows.append(row)
        print(json.dumps(row,ensure_ascii=False),flush=True)
    (args.out_dir/"results.json").write_text(json.dumps({"asr_load_s":round(asr_load,4),"tts_load_s":round(tts_load,4),"input":"synthetic Piper WAVs; not microphone","asr_model":args.asr,"input_dir":str(args.input_dir or args.out_dir),"rows":rows},ensure_ascii=False,indent=2),encoding="utf-8")
if __name__=="__main__":main()


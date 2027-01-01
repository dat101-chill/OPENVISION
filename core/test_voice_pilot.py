import unittest, wave, tempfile, pathlib
from voice_pilot import normalized_words, word_error_rate, validate_transcript, wav_to_16k

class VoiceTests(unittest.TestCase):
    def test_normalization(self):
        self.assertEqual(normalized_words("Ch\u00e0o, B\u1ea0N!"),["ch\u00e0o","b\u1ea1n"])
    def test_wer(self):
        self.assertEqual(word_error_rate("a b c","a b c"),0)
        self.assertAlmostEqual(word_error_rate("a b c","a d"),2/3)
        self.assertEqual(word_error_rate("a","a b"),1)
    def test_empty_transcript(self):
        for t in ("", "   ", "x"*401):
            with self.assertRaises(ValueError):validate_transcript(t)
    def test_pcm_wav_resample(self):
        with tempfile.TemporaryDirectory() as td:
            p=pathlib.Path(td)/"a.wav"
            with wave.open(str(p),"wb") as f:
                f.setnchannels(1);f.setsampwidth(2);f.setframerate(22050);f.writeframes(b"\x00\x08"*22050)
            samples=wav_to_16k(p)
            self.assertEqual(len(samples),16000)
            self.assertAlmostEqual(float(samples[0]),0.0625,places=4)
    def test_reject_stereo(self):
        with tempfile.TemporaryDirectory() as td:
            p=pathlib.Path(td)/"a.wav"
            with wave.open(str(p),"wb") as f:
                f.setnchannels(2);f.setsampwidth(2);f.setframerate(16000);f.writeframes(b"\x00\x00"*160)
            with self.assertRaises(ValueError):wav_to_16k(p)
    def test_valid(self):
        self.assertEqual(validate_transcript("  xin ch\u00e0o "),"xin ch\u00e0o")
if __name__=="__main__":unittest.main()

import { permanentRedirect } from "next/navigation";

export default function RetiredSignalMixer() {
  permanentRedirect("/backtesting");
}

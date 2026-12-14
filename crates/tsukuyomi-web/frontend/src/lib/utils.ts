import { clsx, type ClassValue } from "clsx";
import { twMerge } from "tailwind-merge";

/** classnames, merged the shadcn way: later conflicting utilities win. */
export function cn(...inputs: ClassValue[]) {
  return twMerge(clsx(inputs));
}

# تشغيل الـ Bulk على GitHub Actions (10 Runners متوازية)

الملفات دي جاهزة للرفع على أي حساب GitHub من حساباتك. الـ Workflow
`.github/workflows/bulk.yml` هيشغّل **10 Jobs في نفس الوقت** (كل Job آلة مستقلة):
`hikaru`، `danielnaroditsky`، `nihalsarin`، `fabianocaruana`، و`magnuscarlsen+gothamchess`
— كل مجموعة متقسمة على شاردين (0/1). الكتابة بتروح لـ Cloudflare D1
(`chess-giga-1..9` موزعة بـ `hash % 9`) والتقدم بيتحفظ في KV، فأي Runner
بيكمل من حيث ما وقف. حساب GitHub واحد كفاية تمامًا (الريبو لو public
دقائق الـ Actions المجانية على standard runners). الحسابات التانية تُستخدم
بس لو عملت الريبو private واحتجت دقائق زيادة.

## الطريقة أ — أنا أرفع كل حاجة (أسرع)

1. اعمل Classic PAT من: GitHub → Settings → Developer settings →
   Personal access tokens → Tokens (classic) → Generate new token،
   بالصلاحيات: `repo` + `workflow`.
2. ابعت التوكن هنا في الشات.
3. أنا هعمل الريبو `chess-bulk-fast` وأرفع الملفات وأشغّل الـ Workflow.
4. هيتبقّى خطوة واحدة عليك (30 ثانية): ضيف الـ Secret —
   افتح `https://github.com/<username>/chess-bulk-fast/settings/secrets/actions/new`
   واملا:
   - Name: `CLOUDFLARE_API_TOKEN`
   - Secret: التوكن `cfut_...` اللي بعته في أول رسالة هنا
   (`CF_ACCOUNT_ID` اختياري — السكربت بيكتشفه لوحده).
5. قولّي "تم" وأنا أشغّل الـ 10 Runners من الـ API.

## الطريقة ب — يدوي بالكامل

1. اعمل ريبو جديد public اسمه `chess-bulk-fast` على github.com/new
2. نزّل `chess-bulk-fast-repo.zip` وفكّه، وبعدين من صفحة الريبو:
   **Add file → Upload files** واسحب فولدرات الريبو كلها
   (لازم مجلد `.github/workflows/bulk.yml` يوصل بنفس مساره —
   سحب الفولدر كامل من المتصفح بيحافظ على المسارات).
3. Settings → Secrets and variables → Actions → New repository secret:
   `CLOUDFLARE_API_TOKEN` = التوكن اللي بعته في أول رسالة هنا.
4. تبويب **Actions** → `chess-bulk-fast` → **Run workflow**.

## ملاحظات

- الـ Workflow مبرمج كل 12 ساعة (`schedule`) عشان يكمل تلقائيًا بعد أي
  daily-limit — بعد ما يكتب `DONE_FAST` لكل اللعيبة وقّفه:
  Actions → `chess-bulk-fast` → ⋯ → Disable workflow.
- متابعة: تبويب Actions → اختار الـ Run → كل Job له لوج حي
  (`[player] archive=... unique=... buf=... totalNew=...`).
- الـ Job الواحد بيشتغل لحد 300 دقيقة ثم يفلش ويطلع نظيف
  (التقدم محفوظ في KV)، والـ schedule أو Run التاني بيكملوا.
- الكود ما فيهوش أي توكن مكتوب — التوكن بيتحط Secret بس.

<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

<script lang="ts">
  import type { CloseModalFn } from '#lib/types/utilTypes.js';
  import { setError, superForm, defaults } from 'sveltekit-superforms/client';
  import { zod4 } from 'sveltekit-superforms/adapters';
  import { z } from 'zod';
  import Button from '../Button.svelte';
  import Input from '../Input.svelte';
  import PasswordInput from '../PasswordInput.svelte';
  import ModalBase from './ModalBase.svelte';
  import { showToast } from '../AppToasts.svelte';
  import { fetchRouteApi } from '#lib/api/fetchRouteApi.js';
  import {
    INVALID_STREAM_KEY_MESSAGE,
    isStreamEncryptionKey,
    streamCreate
  } from '#lib/api/resourceOptions.js';
  import { customInvalidateAll } from '../PeriodicInvalidator.svelte';

  interface Props {
    closeModal: CloseModalFn;
  }

  let { closeModal }: Props = $props();

  // Kept out of the superform so the key never enters a store.
  let encryptionKey = $state('');
  let encryptionKeyError = $state('');

  const schema = z.object({
    name: z
      .string()
      .min(1, 'Name must contain at least 1 character')
      .max(255, 'Name must not exceed 255 characters')
  });

  const { form, errors, enhance, submitting } = superForm(defaults(zod4(schema)), {
    SPA: true,
    validators: zod4(schema),
    invalidateAll: false,
    taintedMessage: false,
    async onUpdate({ form }) {
      if (!form.valid) return;

      encryptionKeyError = '';
      if (encryptionKey !== '' && !isStreamEncryptionKey(encryptionKey)) {
        encryptionKeyError = INVALID_STREAM_KEY_MESSAGE;
        return;
      }

      const body = streamCreate(form.data.name, encryptionKey);
      encryptionKey = '';

      const { data, ok } = await fetchRouteApi({
        method: 'POST',
        path: '/streams',
        body
      });

      if (!ok) {
        // Handle API errors
        if (data?.field && data?.reason) {
          // Field-specific error - show in form
          return setError(form, data.field, data.reason);
        } else if (data?.reason) {
          // General error with reason - show toast
          let errorMessage = data.reason;
          if (data.code && data.id) {
            errorMessage += `\n${data.code} (${data.id})`;
          } else if (data.code) {
            errorMessage += `\n${data.code}`;
          }
          showToast({
            type: 'error',
            description: errorMessage,
            duration: 5000
          });
        } else {
          // Fallback error message
          showToast({
            type: 'error',
            description: 'Failed to create stream',
            duration: 5000
          });
        }
        return;
      }

      // Success
      closeModal(async () => {
        await customInvalidateAll();
        showToast({
          type: 'success',
          description: `Stream ${form.data.name} has been added.`,
          duration: 3500
        });
      });
    }
  });
</script>

<ModalBase {closeModal} title="Add new stream">
  <form method="POST" class="flex flex-col h-[400px] gap-4" use:enhance>
    <Input name="name" label="Name" bind:value={$form.name} errorMessage={$errors.name?.[0]} />

    <div class="flex flex-col gap-2">
      <PasswordInput
        label="Encryption key (optional)"
        name="streamEncryptionKey"
        autocomplete="new-password"
        spellcheck="false"
        bind:value={encryptionKey}
        errorMessage={encryptionKeyError}
      />
      <span class="text-xs text-shade-d200 dark:text-shade-l700 ml-1">
        Standard base64 of 32 random bytes. The server must have an encryption key configured.
      </span>
    </div>

    <div class="flex justify-end gap-3 mt-auto w-full">
      <Button type="button" variant="text" class="w-2/5" onclick={() => closeModal()}>
        Cancel
      </Button>
      <Button type="submit" variant="contained" class="w-2/5" disabled={$submitting}>Create</Button>
    </div>
  </form>
</ModalBase>
